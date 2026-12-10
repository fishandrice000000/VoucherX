package com.bethere.reservation;

import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.dao.DataAccessException;
import org.springframework.stereotype.Service;

import com.bethere.session.SessionEntryState;
import com.bethere.session.TicketSessionMapper;
import com.bethere.session.TicketSessionMapper.PurchaseEntry;
import com.bethere.purchase.PurchaseRequestMapper;
import com.bethere.admission.CircuitBreaker;
import com.bethere.admission.DependencyCircuitBreaker;
import com.bethere.common.ResultUnavailableException;

import jakarta.annotation.PreDestroy;

/** 在同一 Redis 实例上读取原号过滤器与场次路由。缺键时各请求等待后台唯一持有者完成重建。 */
@Service
@EnableConfigurationProperties({ PurchaseFilterRebuildProperties.class, PendingCacheSettings.class })
public final class PurchaseEntryIndex {
    /** 记录重建的主库错误，后台稍后重试。 */
    private static final Logger LOGGER = LoggerFactory.getLogger(PurchaseEntryIndex.class);
    /** 同一个预占脚本及其连接。 */
    private final LuaReservationStore store;
    /** 主库分页扫描；每页用完即归还连接。 */
    private final PurchaseRequestMapper requests;
    /** 撤销被替换进程的场次绑定。 */
    private final TicketSessionMapper sessions;
    /** 过滤器查询的通信熔断器，可信缺键算作依赖正常应答。 */
    private final CircuitBreaker breaker;
    /** 应用于前台等待、持有者租约和每类分页的启动配置。 */
    private final PurchaseFilterRebuildProperties rebuildConfig;
    /** 本人待锁票 GET 的回填期限。 */
    private final PendingCacheSettings pendingCache;
    /** 完整消息可能晚于主库扫描登记，失去原占用目录后不能相信位图阴性。 */
    private final boolean broker;
    /** Redis 脚本认领和续约均使用此毫秒数字串。 */
    private final String leaseMillis;
    /** 同一 JVM 的等待者共用的本次任务。 */
    private CompletableFuture<Void> rebuilding;
    /** 可在容器关闭时中断的重建线程。 */
    private Thread worker;

    /**
     * 装配实际 Lua 连接、主库和独立熔断窗口。
     * @param store 预占脚本
     * @param requests 普通池主库原号扫描
     * @param sessions 原实例基线及条件撤销
     * @param properties Redis 通信参数
     * @param pendingCache 待锁票缓存过期配置
     * @param rebuildConfig 前台等待与后台重建参数
     * @param handoff 首次受理持久化策略
     */
    PurchaseEntryIndex(LuaReservationStore store, PurchaseRequestMapper requests, TicketSessionMapper sessions,
            RedisPurchaseProperties properties, PurchaseFilterRebuildProperties rebuildConfig,
            PendingCacheSettings pendingCache, com.bethere.purchase.PurchaseHandoff handoff) {
        this.broker = handoff.broker();
        this.pendingCache = pendingCache;
        this.store = store;
        this.requests = requests;
        this.sessions = sessions;
        this.rebuildConfig = rebuildConfig;
        this.leaseMillis = Long.toString(rebuildConfig.leaseDuration().toMillis());
        breaker = new DependencyCircuitBreaker(properties.breakerWindow(), properties.breakerCooldown(),
                properties.breakerMinimum(), properties.breakerFailurePercent(), properties.breakerProbes());
    }

    /**
     * 从同次脚本读取申请号及已缓存的场次入口。
     * @param session 场次编号，仅查询原号的 GET 传零
     * @param request 全局原号
     * @return 原号是否可能已受理，以及匹配当前实例的入口
     * @throws ResultUnavailableException Redis 通信失败或熔断
     * @throws TimeoutException 等待重建超出本次请求窗口，后台仍继续重建
     * @throws InterruptedException 等待重建期间调用线程被中断
     */
    public Probe lookup(long session, UUID request)
            throws ResultUnavailableException, InterruptedException, TimeoutException {
        return parseProbe(probe("index-probe", Long.toString(session), request.toString()));
    }

    /**
     * 同次探测原号过滤器和本人待锁票快照，未命中时只向一个读者授予回填资格。
     * @param user 认证账号
     * @param request 原申请号
     * @return 是否可能受理、已缓存的场次或本次查库可用的回填凭据
     * @throws ResultUnavailableException Redis 失联或答复异常
     * @throws InterruptedException 等待位图重建时被中断
     * @throws TimeoutException 前台重建等待超时
     */
    public PendingProbe lookupPending(long user, UUID request)
            throws ResultUnavailableException, InterruptedException, TimeoutException {
        UUID token = UUID.randomUUID();
        String result = probe("pending-get", request.toString(), Long.toString(user), token.toString(),
                Long.toString(pendingCache.ttlMillis()));
        return switch (result) {
            case "NO" -> new PendingProbe(false, null, null);
            case "MISS" -> new PendingProbe(true, null, null);
            case "FILL" -> new PendingProbe(true, null, token);
            default -> {
                if (result.startsWith("HIT:")) {
                    try {
                        yield new PendingProbe(true, Long.valueOf(result.substring(4)), null);
                    } catch (NumberFormatException malformed) {
                        throw new ResultUnavailableException(malformed);
                    }
                }
                throw new ResultUnavailableException(new IllegalStateException("未知待锁票缓存答复"));
            }
        };
    }

    /**
     * 仅在原预占尚未结清时登记刷盘确认和第一份待锁票快照。
     * @param hold 预占时的完整归属
     * @param server 预占所属实例
     * @throws ResultUnavailableException Redis 操作失败或数据缺失
     */
    public void confirmBroker(PurchaseReservation hold, String server) throws ResultUnavailableException {
        String result = store.call("mq-confirm", hold.requestId().toString(), Long.toString(hold.userId()),
                Long.toString(hold.sessionId()), Long.toString(hold.reservationVersion()), server,
                Long.toString(pendingCache.ttlMillis()));
        if (!"ABSENT".equals(result) && !result.equals("CONFIRMED:" + hold.sessionId())) {
            throw new ResultUnavailableException(new IllegalStateException("无法写入受理标记"));
        }
    }

    /**
     * 发送结果未知时只核对同一原占用，绝不触发需要查库的位图重建。
     * @param hold 可信预占
     * @param server 预占所属实例
     * @return 当前原占用已有持久化确认时为真
     * @throws ResultUnavailableException Redis 核实失败
     */
    public boolean brokerConfirmed(PurchaseReservation hold, String server) throws ResultUnavailableException {
        String result = store.call("mq-evidence", hold.requestId().toString(), Long.toString(hold.userId()),
                Long.toString(hold.sessionId()), Long.toString(hold.reservationVersion()), server);
        if ("HELD".equals(result)) {
            return false;
        }
        return evidence(result) == hold.sessionId();
    }

    /**
     * 主库暂未登记时按本人原号查找持久化确认，未确认的预占只能答复结果未知。
     * @param user 认证账号
     * @param request 原申请号
     * @return 本人已确认的场次，无本人占用时为空
     * @throws ResultUnavailableException Redis 不可读或本人仍有未决预占
     */
    public Long confirmedSession(long user, UUID request) throws ResultUnavailableException {
        String result = store.call("mq-evidence", request.toString(), Long.toString(user), "", "", "");
        return "ABSENT".equals(result) ? null : evidence(result);
    }

    /**
     * 读取正整数场次。缺少确认时禁止将预占当作受理。
     * @param result Lua 的本人核实结果
     * @return 确认标记对应的场次
     * @throws ResultUnavailableException 缺少确认或标记内容异常
     */
    private static long evidence(String result) throws ResultUnavailableException {
        if (result.startsWith("CONFIRMED:")) {
            try {
                long session = Long.parseLong(result.substring("CONFIRMED:".length()));
                if (session > 0) {
                    return session;
                }
            } catch (NumberFormatException failure) {
                throw new ResultUnavailableException(failure);
            }
        }
        throw new ResultUnavailableException(new IllegalStateException("受理结果尚待核实"));
    }

    /**
     * 读取当前实例全部未结清预占，覆盖在 Broker 等待消费的工作。
     * @return 未结清数量
     * @throws ResultUnavailableException 无法取得可信在途数量
     */
    public long holdCount() throws ResultUnavailableException {
        try {
            return Long.parseLong(store.call("hold-count", "", ""));
        } catch (NumberFormatException failure) {
            throw new ResultUnavailableException(failure);
        }
    }

    /**
     * 主库确认本人 PENDING 后凭原读者令牌回填。提交后删键或令牌过期都会使回填失效。
     * @param user 主库已确认的本人账号
     * @param request 原申请号
     * @param session 主库已确认的场次
     * @param token 本次查库前取得的单次令牌
     * @throws ResultUnavailableException Redis 未返回可信的回填结果
     */
    public void cachePending(long user, UUID request, long session, UUID token) throws ResultUnavailableException {
        String answer = store.call("pending-fill", request.toString(), token.toString(), Long.toString(user),
                Long.toString(session));
        if (!"OK".equals(answer) && !"SKIP".equals(answer)) {
            throw new ResultUnavailableException(new IllegalStateException("未知待锁票回填答复"));
        }
    }

    /**
     * 使用入口现有的 Redis 通信熔断和位图重建等待预算完成探测。
     * @param arguments 同一次 Redis 脚本的操作和参数
     * @return 位图就绪时的原始答复
     * @throws ResultUnavailableException Redis 未确认或重建失败
     * @throws InterruptedException 等待重建时被中断
     * @throws TimeoutException 等待超过本次预算
     */
    private String probe(String... arguments)
            throws ResultUnavailableException, InterruptedException, TimeoutException {
        long deadline = System.nanoTime() + TimeUnit.NANOSECONDS.convert(rebuildConfig.waitTimeout());
        while (true) {
            var acquired = breaker.tryAcquire();
            if (acquired.isEmpty()) {
                throw new ResultUnavailableException(new IllegalStateException("过滤器查询熔断"));
            }
            String answer;
            try (var permit = acquired.orElseThrow()) {
                try {
                    answer = store.call(arguments);
                    permit.complete(true);
                } catch (ResultUnavailableException failure) {
                    permit.complete(false);
                    throw failure;
                }
            }
            if ("RECOVERING".equals(answer)) {
                throw new ResultUnavailableException(new IllegalStateException("旧版消息未核账，限制为故障查回"));
            }
            if (!"BUILD".equals(answer)) {
                return answer;
            }
            try {
                startRebuild().get(deadline - System.nanoTime(), TimeUnit.NANOSECONDS);
            } catch (ExecutionException failure) {
                throw new ResultUnavailableException(failure.getCause());
            }
        }
    }

    /**
     * 解码位图答复。只有脚本明确给出 NO 才允许跳过主库查回。
     * @param answer 含实例标识和可选场次路由的脚本结果
     * @return 已核对的原号结论及场次路由
     * @throws ResultUnavailableException 脚本字段不完整或值无法识别
     */
    private static Probe parseProbe(String answer) throws ResultUnavailableException {
        String[] fields = answer.split("\\|", -1);
        try {
            boolean maybe = switch (fields[0]) {
                case "MAYBE" -> true;
                case "NO" -> false;
                default -> throw new IllegalArgumentException("无法识别原号结论");
            };
            if (fields.length < 3 || fields[1].length() != 40) {
                throw new IllegalArgumentException("缺少过滤器实例");
            }
            if (fields.length == 3 && fields[2].isEmpty()) {
                return new Probe(maybe, null);
            }
            if (fields.length != 4) {
                throw new IllegalArgumentException("场次路由字段数不符");
            }
            SessionEntryState state = switch (fields[3]) {
                case "ENABLED" -> SessionEntryState.OPEN;
                case "PAUSED" -> SessionEntryState.PAUSED_FOR_INSPECTION;
                default -> throw new IllegalArgumentException("无法识别场次状态");
            };
            return new Probe(maybe, new Route(Long.parseLong(fields[2]), fields[1], state));
        } catch (IllegalArgumentException malformed) {
            throw new ResultUnavailableException(malformed);
        }
    }

    /**
     * 只在主库实际读到的实例仍持有当前启用或暂停的版本时登记路由。
     * @param session 场次编号
     * @param row 刚读取的场次入口
     * @throws ResultUnavailableException Redis 通信失败
     */
    public void cacheRoute(long session, PurchaseEntry row) throws ResultUnavailableException {
        if (row.redisServerId() != null && row.entryState() != SessionEntryState.REBUILDING) {
            store.call("cache-route", Long.toString(session), Long.toString(row.reservationVersion()),
                    row.redisServerId(),
                    row.entryState() == SessionEntryState.OPEN ? "ENABLED" : "PAUSED");
        }
    }

    /**
     * 创建或加入本进程后台任务。Redis 租约决定哪个进程可以扫描和发布。
     * @return 完成后应重新探测的共享通知
     */
    private synchronized CompletableFuture<Void> startRebuild() {
        if (rebuilding == null || rebuilding.isDone()) {
            var done = new CompletableFuture<Void>();
            rebuilding = done;
            worker = Thread.ofVirtual().name("purchase-index-rebuild").start(() -> {
                try {
                    rebuild();
                    done.complete(null);
                } catch (Exception failure) {
                    done.completeExceptionally(failure);
                }
            });
        }
        return rebuilding;
    }

    /**
     * 轮询跨进程租约。先收集在途原号，再读取已提交原号；期间获准的新占同时写入准备中的位图。
     * @throws InterruptedException 任务关闭
     * @throws ResultUnavailableException Redis 不可访问
     */
    private void rebuild() throws InterruptedException, ResultUnavailableException {
        while (!Thread.currentThread().isInterrupted()) {
            String owner = UUID.randomUUID().toString();
            String server = store.call("index-begin", owner, leaseMillis);
            if ("READY".equals(server)) {
                return;
            }
            if (!"WAIT".equals(server)) {
                if (server.length() != 40) {
                    throw new ResultUnavailableException(new IllegalStateException("无法确认重建所属实例"));
                }
                try {
                    if (copyPages(owner, server)) {
                        return;
                    }
                } catch (DataAccessException failure) {
                    LOGGER.warn("重建原号过滤器的主库分页失败，将重新认领", failure);
                }
            }
            Thread.sleep(rebuildConfig.retryInterval());
        }
        throw new InterruptedException("过滤器重建已停止");
    }

    /**
     * 逐页复制原号，所有 Redis 写入均校验同一租约与实例。先撤销旧实例的场次登记资格，
     * 使持有旧实例凭据的迟到事务在主库扫描前完成或失去插入资格。
     * @param owner 本次唯一租约值
     * @param server 创建准备位图的 Redis 实例
     * @return 当前持有者成功发布时为真
     * @throws ResultUnavailableException Redis 未确认
     */
    private boolean copyPages(String owner, String server) throws ResultUnavailableException {
        if (!fencePreviousInstances(owner, server)) {
            return false;
        }
        String cursor = "0";
        do {
            cursor = store.call("index-active", owner, server, leaseMillis, cursor,
                    Integer.toString(rebuildConfig.activeScanCount()));
            if ("LOST".equals(cursor)) {
                return false;
            }
        } while (!"0".equals(cursor));

        String after = null;
        do {
            List<String> page = requests.scanFilterIds(after, rebuildConfig.requestPageSize());
            var arguments = new ArrayList<>(List.of("index-add", owner, server, leaseMillis));
            arguments.addAll(page);
            if (!"OK".equals(store.call(arguments.toArray(String[]::new)))) {
                return false;
            }
            if (page.size() < rebuildConfig.requestPageSize()) {
                break;
            }
            after = page.getLast();
        } while (true);
        boolean recovering = broker && sessions.hasUnboundPausedSession();
        return "OK".equals(store.call("index-publish", owner, server, recovering ? "RECOVERING" : "READY"));
    }

    /**
     * 撤销查询时仍绑定其他进程的场次。条件更新与受理共享锁互斥；每页核对租约，
     * 避免失去所有权的任务清除后来绑定的主库基线。
     * @param owner 当前重建者
     * @param server 预期唯一 Redis 服务端点的运行标识
     * @return 全部旧凭据均已处理时为真
     * @throws ResultUnavailableException 无法确认租约
     */
    private boolean fencePreviousInstances(String owner, String server) throws ResultUnavailableException {
        while (true) {
            var page = sessions.findOtherBindings(server, rebuildConfig.bindingPageSize());
            if (page.isEmpty()) {
                return true;
            }
            if (!"OK".equals(store.call("index-add", owner, server, leaseMillis))) {
                return false;
            }
            for (var old : page) {
                sessions.revokeBinding(old);
            }
        }
    }

    /** 中断后台等待，不跨应用重启保留持有者。 */
    @PreDestroy
    synchronized void shutdown() {
        if (worker != null) {
            worker.interrupt();
        }
    }

    /**
     * 本人 GET 在可信过滤器上取得的答复。
     * @param maybe 原号可能已受理
     * @param session 缓存命中的本人场次，其余为空
     * @param token 仅当本次读者获准按主库结果回填时有值
     */
    public record PendingProbe(boolean maybe, Long session, UUID token) {
    }

    /**
     * 一次原子读取的过滤器结果和可选场次缓存。
     * @param maybe 原号可能在主库
     * @param route 缓存未命中时为空
     */
    public record Probe(boolean maybe, Route route) {
    }

    /**
     * 当前实例已验证的场次入口。
     * @param version 原预占版本
     * @param server 主库授权的运行实例
     * @param state 当前可新占或只可核实的入口状态
     */
    public record Route(long version, String server, SessionEntryState state) {
    }
}
