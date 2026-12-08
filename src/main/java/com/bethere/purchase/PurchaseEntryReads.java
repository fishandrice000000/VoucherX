package com.bethere.purchase;

import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.LockSupport;
import java.util.function.Supplier;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import com.bethere.session.SessionVersion;
import com.bethere.session.TicketSessionMapper;
import com.bethere.session.TicketSessionMapper.PurchaseEntry;

/** 合并已经到达同一查询点的请求，并在 Redis 故障时限制单实例回查普通池的速率与并发。 */
@Component
final class PurchaseEntryReads {
    /** 本场显式开启才注入的隔离实验探针。 */
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private com.bethere.eval.ExperimentProbe experiment;

    /** 主库入口与基线点查。 */
    private final TicketSessionMapper sessions;
    /** 显式核实查无后的主库复核预算。 */
    private final Budget verification;
    /** 已经结束 Redis 查无、等待开始主库复核的批次。 */
    private final ConcurrentHashMap<Baseline, CompletableFuture<Boolean>> checks = new ConcurrentHashMap<>();
    /** 等待同一个冷场次入口的请求。 */
    private final ConcurrentHashMap<Long, CompletableFuture<Optional<PurchaseEntry>>> cold = new ConcurrentHashMap<>();
    /** 普通与核实 POST 的故障预算。 */
    private final Budget post;
    /** GET 查回的独立故障预算。 */
    private final Budget get;

    /**
     * 创建本实例部署份额。多实例时各实例额度求和为部署总预算。
     * @param sessions 主库场次查询
     * @param verificationRate 每秒最多执行的核实查无基线查询
     * @param postRate 每秒 POST 回查上限
     * @param getRate 每秒保留给 GET 的查回数
     * @param verificationParallel 显式核实通道的并发预算
     * @param postParallel POST 的在途预算
     * @param getParallel GET 的在途预算
     */
    PurchaseEntryReads(TicketSessionMapper sessions,
            @Value("${bethere.lookup.verification-per-second}") int verificationRate,
            @Value("${bethere.lookup.post-per-second}") int postRate,
            @Value("${bethere.lookup.get-per-second}") int getRate,
            @Value("${bethere.lookup.verification-concurrency}") int verificationParallel,
            @Value("${bethere.lookup.post-concurrency}") int postParallel,
            @Value("${bethere.lookup.get-concurrency}") int getParallel) {
        this.sessions = sessions;
        this.verification = new Budget(verificationRate, verificationParallel);
        this.post = new Budget(postRate, postParallel);
        this.get = new Budget(getRate, getParallel);
    }

    /**
     * 仅在执行窗口开始前合并查同一场次的请求。
     * @param session 场次编号
     * @return 主库当前入口
     */
    Optional<PurchaseEntry> cold(long session) {
        return batch(cold, session, false, () -> sessions.findPurchaseEntry(session));
    }

    /**
     * 在前置点查对照组逐笔读取场次。
     * @param session 本次提交的场次号
     * @return 当前主库入口
     */
    Optional<PurchaseEntry> point(long session) {
        return sessions.findPurchaseEntry(session);
    }

    /**
     * 显式核实没有原占用后，再次确认当前版本与实例。
     * @param version 已经完成 Redis 查无的版本
     * @param server Redis 原实例
     * @return 主库仍确认该绑定时为真
     */
    boolean confirms(SessionVersion version, String server) {
        return batch(checks, new Baseline(version, server), true, () -> {
            try (var permit = verification.acquire()) {
                return permit != null && sessions.findRedisServer(version).filter(server::equals).isPresent();
            }
        });
    }

    /**
     * 同批成员共用查询；先从集合摘除批次才发 SQL，后来的请求不会读取早于其 Redis 查无的快照。
     * @param <K> 同批键类型
     * @param <V> 读取结果类型
     * @param batches 当前尚未发起 SQL 的批次
     * @param key 精确查回范围
     * @param afterRedisRead 是否要求 SQL 开始前关闭入组窗口
     * @param read 主库读取
     * @return 本批次读取结果
     */
    private static <K, V> V batch(ConcurrentHashMap<K, CompletableFuture<V>> batches, K key, boolean afterRedisRead,
            Supplier<V> read) {
        var created = new CompletableFuture<V>();
        var current = batches.putIfAbsent(key, created);
        if (current == null) {
            if (afterRedisRead) {
                LockSupport.parkNanos(1_000_000L);
                batches.remove(key, created);
            }
            try {
                V result = read.get();
                created.complete(result);
                return result;
            } catch (RuntimeException | Error failure) {
                created.completeExceptionally(failure);
                throw failure;
            } finally {
                if (!afterRedisRead) {
                    batches.remove(key, created);
                }
            }
        }
        try {
            return current.join();
        } catch (CompletionException failure) {
            if (failure.getCause() instanceof RuntimeException cause) {
                throw cause;
            }
            throw failure;
        }
    }

    /**
     * 尝试占用一次故障查回预算。
     * @param queryOnly 是否为独立 GET
     * @return 需在查回后关闭的许可；无额度返回空
     */
    Permit acquire(boolean queryOnly) {
        return (queryOnly ? get : post).acquire();
    }

    /**
     * 逐号记录 Redis 故障时的许可与归还，旁路组保留相同的实际主库查询。
     * @param queryOnly 是否只读 GET
     * @param id 真实购票原号
     * @return 取得的并发许可，预算耗尽时为空
     */
    Permit acquire(boolean queryOnly, java.util.UUID id) {
        if (experiment == null) {
            return acquire(queryOnly);
        }
        var branch = queryOnly ? "get" : "post";
        Object[] fields = { "requestId", id, "branch", branch, "bypass", experiment.fallbackBypass };
        var budget = queryOnly ? get : post;
        Permit permit;
        if (experiment.fallbackBypass) {
            permit = () -> {
            };
        } else {
            // 在与实际授予相同的临界区读取失败原因，避免别的请求先释放槽位。
            synchronized (budget) {
                permit = budget.acquire();
                if (permit == null) {
                    experiment.event("lookup_rejected", "requestId", id, "branch", branch, "bypass", false,
                            "reason", budget.running >= budget.parallel ? "concurrency" : "token");
                    return null;
                }
            }
        }
        experiment.event("lookup_permit", fields);
        return () -> {
            try {
                experiment.event("lookup_returned", fields);
            } finally {
                permit.close();
            }
        };
    }

    /**
     * 归还回查并发名额。
     */
    interface Permit extends AutoCloseable {
        /** 查询结束释放名额。 */
        @Override
        void close();
    }

    /**
     * 已读 Redis 的精确范围。
     * @param version 场次及版本
     * @param server 实例
     */
    private record Baseline(SessionVersion version, String server) {
    }

    /** 使用单调时间补充令牌，发出许可前同时检查并发。 */
    private static final class Budget {
        /** 每秒令牌补充数及最大突发数。 */
        private final int rate;
        /** 最大同时读取数。 */
        private final int parallel;
        /** 最近补充的单调时刻。 */
        private long previous = System.nanoTime();
        /** 当前令牌余量。 */
        private double tokens;
        /** 正在查回的请求数。 */
        private int running;

        /**
         * 创建一个独立回查通道。
         * @param rate 每秒补充数
         * @param parallel 同时运行上限
         * @throws IllegalArgumentException 参数小于一
         */
        Budget(int rate, int parallel) {
            if (rate < 1 || parallel < 1) {
                throw new IllegalArgumentException("回查预算必须为正数");
            }
            this.rate = rate;
            this.parallel = parallel;
            tokens = rate;
        }

        /**
         * 检查并扣减一个令牌和一个并发名额。
         * @return 成功时为名额释放动作，耗尽时为空
         */
        synchronized Permit acquire() {
            long now = System.nanoTime();
            tokens = Math.min(rate, tokens + (now - previous) / 1_000_000_000.0 * rate);
            previous = now;
            if (tokens < 1 || running >= parallel) {
                return null;
            }
            tokens--;
            running++;
            return this::release;
        }

        /** 释放正在执行的查回名额。 */
        private synchronized void release() {
            running--;
        }
    }
}
