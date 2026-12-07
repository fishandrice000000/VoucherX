package com.voucherx.reservation;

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

import com.voucherx.activity.ActivityEntryState;
import com.voucherx.activity.CouponActivityMapper;
import com.voucherx.activity.CouponActivityMapper.ClaimEntry;
import com.voucherx.claim.ClaimRequestMapper;
import com.voucherx.admission.CircuitBreaker;
import com.voucherx.admission.DependencyCircuitBreaker;
import com.voucherx.common.ResultUnavailableException;

import jakarta.annotation.PreDestroy;

/** 在同一 Redis 实例上读取原号过滤器与活动路由。缺键时各请求等待后台唯一持有者完成重建。 */
@Service
@EnableConfigurationProperties(ClaimFilterRebuildProperties.class)
public final class ClaimEntryIndex {
    /** 记录重建的主库错误，后台稍后重试。 */
    private static final Logger LOGGER = LoggerFactory.getLogger(ClaimEntryIndex.class);
    /** 同一个预占脚本及其连接。 */
    private final LuaReservationStore store;
    /** 主库分页扫描；每页用完即归还连接。 */
    private final ClaimRequestMapper requests;
    /** 撤销被替换进程的活动绑定。 */
    private final CouponActivityMapper activities;
    /** 过滤器查询的通信熔断器，可信缺键算作依赖正常应答。 */
    private final CircuitBreaker breaker;
    /** 应用于前台等待、持有者租约和每类分页的启动配置。 */
    private final ClaimFilterRebuildProperties rebuildConfig;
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
     * @param activities 原实例基线及条件撤销
     * @param properties Redis 通信参数
     * @param rebuildConfig 前台等待与后台重建参数
     */
    ClaimEntryIndex(LuaReservationStore store, ClaimRequestMapper requests, CouponActivityMapper activities,
            RedisClaimProperties properties, ClaimFilterRebuildProperties rebuildConfig) {
        this.store = store;
        this.requests = requests;
        this.activities = activities;
        this.rebuildConfig = rebuildConfig;
        this.leaseMillis = Long.toString(rebuildConfig.leaseDuration().toMillis());
        breaker = new DependencyCircuitBreaker(properties.breakerWindow(), properties.breakerCooldown(),
                properties.breakerMinimum(), properties.breakerFailurePercent(), properties.breakerProbes());
    }

    /**
     * 从同次脚本读取申请号及已缓存的活动入口。
     * @param activity 活动编号，仅查询原号的 GET 传零
     * @param request 全局原号
     * @return 原号是否可能已受理，以及匹配当前实例的入口
     * @throws ResultUnavailableException Redis 通信失败或熔断
     * @throws TimeoutException 等待重建超出本次请求窗口，后台仍继续重建
     * @throws InterruptedException 等待重建期间调用线程被中断
     */
    public Probe lookup(long activity, UUID request)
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
                    answer = store.call("index-probe", Long.toString(activity), request.toString());
                    permit.complete(true);
                } catch (ResultUnavailableException failure) {
                    permit.complete(false);
                    throw failure;
                }
            }
            if (!"BUILD".equals(answer)) {
                return parseProbe(answer);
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
     * @param answer 含实例标识和可选活动路由的脚本结果
     * @return 已核对的原号结论及活动路由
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
                throw new IllegalArgumentException("活动路由字段数不符");
            }
            ActivityEntryState state = switch (fields[3]) {
                case "ENABLED" -> ActivityEntryState.OPEN;
                case "PAUSED" -> ActivityEntryState.PAUSED_FOR_INSPECTION;
                default -> throw new IllegalArgumentException("无法识别活动状态");
            };
            return new Probe(maybe, new Route(Long.parseLong(fields[2]), fields[1], state));
        } catch (IllegalArgumentException malformed) {
            throw new ResultUnavailableException(malformed);
        }
    }

    /**
     * 只在主库实际读到的实例仍持有当前启用或暂停的版本时登记路由。
     * @param activity 活动编号
     * @param row 刚读取的活动入口
     * @throws ResultUnavailableException Redis 通信失败
     */
    public void cacheRoute(long activity, ClaimEntry row) throws ResultUnavailableException {
        if (row.redisServerId() != null && row.entryState() != ActivityEntryState.REBUILDING) {
            store.call("cache-route", Long.toString(activity), Long.toString(row.reservationVersion()),
                    row.redisServerId(),
                    row.entryState() == ActivityEntryState.OPEN ? "ENABLED" : "PAUSED");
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
            worker = Thread.ofVirtual().name("claim-index-rebuild").start(() -> {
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
     * 逐页复制原号，所有 Redis 写入均校验同一租约与实例。先撤销旧实例的活动登记资格，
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
        return "OK".equals(store.call("index-publish", owner, server));
    }

    /**
     * 撤销查询时仍绑定其他进程的活动。条件更新与受理共享锁互斥；每页核对租约，
     * 避免失去所有权的任务清除后来绑定的主库基线。
     * @param owner 当前重建者
     * @param server 预期唯一 Redis 服务端点的运行标识
     * @return 全部旧凭据均已处理时为真
     * @throws ResultUnavailableException 无法确认租约
     */
    private boolean fencePreviousInstances(String owner, String server) throws ResultUnavailableException {
        while (true) {
            var page = activities.findOtherBindings(server, rebuildConfig.bindingPageSize());
            if (page.isEmpty()) {
                return true;
            }
            if (!"OK".equals(store.call("index-add", owner, server, leaseMillis))) {
                return false;
            }
            for (var old : page) {
                activities.revokeBinding(old);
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
     * 一次原子读取的过滤器结果和可选活动缓存。
     * @param maybe 原号可能在主库
     * @param route 缓存未命中时为空
     */
    public record Probe(boolean maybe, Route route) {
    }

    /**
     * 当前实例已验证的活动入口。
     * @param version 原预占版本
     * @param server 主库授权的运行实例
     * @param state 当前可新占或只可核实的入口状态
     */
    public record Route(long version, String server, ActivityEntryState state) {
    }
}
