package com.bethere.common;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.EnumMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;

import org.aopalliance.intercept.MethodInterceptor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.aop.framework.ProxyFactory;
import org.springframework.boot.actuate.endpoint.annotation.Endpoint;
import org.springframework.boot.actuate.endpoint.annotation.ReadOperation;
import org.springframework.boot.actuate.endpoint.annotation.WriteOperation;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;

import com.zaxxer.hikari.HikariDataSource;

import io.opentelemetry.api.trace.SpanContext;
import io.opentelemetry.context.Context;
import jakarta.annotation.PreDestroy;

/** 评测时记录逻辑连接的借用、持有、提交和库存更新。 */
@Component
@Profile("test")
@Endpoint(id = "poolleases")
@ConditionalOnProperty(name = "bethere.observation.pool-leases", havingValue = "true")
public final class PoolLeaseProbe {
    /** 每秒区间的纳秒长度。 */
    private static final long SECOND = 1_000_000_000L;
    /** 进入逐笔慢提交统计的 JDBC 调用下限。 */
    private static final long SLOW_COMMIT_NS = 80_000_000L;
    /** 每个完成秒保留的慢提交样本上限。 */
    private static final int SLOW_COMMIT_LIMIT = 64;
    /** 持有分布的各桶上界，末尾另计溢出桶。 */
    private static final long[] HOLD_BUCKET_MS = { 1, 2, 5, 10, 20, 50, 100, 200, 500, 1_000, 5_000 };
    /** 仅在评测进程中启用申请号透传。 */
    private static volatile boolean enabled;
    /** 当前线程处理的原申请号。 */
    private static final ThreadLocal<UUID> REQUEST = new ThreadLocal<>();
    /** 保留业务调用栈，用借用点识别当前连接所属阶段。 */
    private static final StackWalker CALLS = StackWalker.getInstance();
    /** 运行时加载的 Connector/J 会话编号方法，普通业务无此编译依赖。 */
    private static final Method SESSION_ID = mysqlSessionMethod();
    /** 与 OTel 日志上下文对齐的长持有事件。 */
    private static final Logger LOGGER = LoggerFactory.getLogger(PoolLeaseProbe.class);

    /** 在业务线程外维护借还、分秒计数和采样明细。 */
    private final PoolLeaseRecorder recorder = new PoolLeaseRecorder();
    /** 在借用线程立即分配回传给入口探针的唯一租约号。 */
    private final AtomicLong leaseIds = new AtomicLong();
    /** 已处理事件中最晚的单调时刻，用于给读取回执确定一致的时间边界。 */
    private long latestEvent;
    /** 校准 UTC 时间和单调时间的映射。 */
    private final long epochOffset = System.currentTimeMillis() * 1_000_000L - System.nanoTime();
    /** 从进程开始累积的借还计数和分秒连接占用。 */
    private final Map<Long, EnumMap<Stage, Row>> seconds = new TreeMap<>();
    /** 尚未归还的连接，抓取回执时也计入已发生的持有区间。 */
    private final Map<Long, Lease> active = new LinkedHashMap<>();
    /** 实验长样本按秒封顶，每秒保留回执中观察到的慢连接。 */
    private final Map<Long, List<Map<String, Object>>> tails = new TreeMap<>();
    /** 是否记录独立的提交事件明细。 */
    private final boolean commitDetails;
    /** 是否为采样锁票操作关联服务端语句。 */
    private final boolean lockSqlDetails;
    /** 为 011-2 采样购票关联首次借用和所有受理写提交。 */
    @Value("${bethere.observation.purchase-entry-details:false}")
    private boolean purchaseEntryDetails;
    /** 按 JDBC 调用完成秒保存提交计数与限量样本。 */
    private final Map<Long, CommitSecond> commitSeconds = new TreeMap<>();
    /** 与业务稳态时间线对齐的整秒起点，设定前归到开压前计数。 */
    private long anchor;
    /** 已由汇总线程登记的成功借用次数。 */
    private long borrowed;
    /** 本进程完成归还的次数。 */
    private long returned;
    /** 对齐之前借出并归还的次数。 */
    private long beforeAnchor;
    /** 未成功借到连接的次数。 */
    private long borrowFailures;

    /**
     * 启用申请号关联，等评测端发送稳态时间原点。
     * @param commitDetails 是否在连接统计之外采集独立提交样本
     * @param lockSqlDetails 是否记录锁票查询和写入的物理会话
     */
    PoolLeaseProbe(@Value("${bethere.observation.pool-commit-details:false}") boolean commitDetails,
            @Value("${bethere.observation.lock-sql-details:false}") boolean lockSqlDetails) {
        this.lockSqlDetails = lockSqlDetails;
        this.commitDetails = commitDetails;
        enabled = true;
    }

    /** 关闭评测进程时停止申请号透传，并等待剩余统计事件处理完毕。 */
    @PreDestroy
    void disable() {
        enabled = false;
        recorder.close();
    }

    /**
     * 在当前业务调用内保留申请号，嵌套调用退出后恢复上层上下文。
     * @param <T> 业务返回类型
     * @param requestId 业务原号
     * @param action 原始业务调用
     * @return 原始业务返回值
     */
    public static <T> T withRequest(UUID requestId, Supplier<T> action) {
        if (!enabled) {
            return action.get();
        }
        UUID previous = REQUEST.get();
        REQUEST.set(requestId);
        try {
            return action.get();
        } finally {
            if (previous == null) {
                REQUEST.remove();
            } else {
                REQUEST.set(previous);
            }
        }
    }

    /**
     * 让 Hikari 的类型、管理接口和原有配置保持可用，只计量 getConnection 调用。
     * @param source 已初始化的 Hikari 数据源
     * @param checkin 是否为验票专池
     * @return 仍可按 HikariDataSource 使用的代理
     */
    HikariDataSource instrument(HikariDataSource source, boolean checkin) {
        ProxyFactory factory = new ProxyFactory(source);
        factory.setProxyTargetClass(true);
        factory.addAdvice((MethodInterceptor) call -> {
            if (!call.getMethod().getName().equals("getConnection")) {
                return call.proceed();
            }
            PurchaseEntryProbe entry = purchaseEntryDetails && !checkin ? PurchaseEntryProbe.current() : null;
            boolean first = entry != null && entry.startBorrow(REQUEST.get());
            long requested = System.nanoTime();
            Connection connection;
            try {
                connection = (Connection) call.proceed();
            } catch (SQLException failure) {
                recorder.record(() -> borrowFailures++);
                throw failure;
            }
            long acquired = System.nanoTime();
            if (first) {
                entry.endBorrow(requested, acquired);
            }
            Stage stage = checkin ? Stage.CHECK_IN : classify();
            Lease lease = borrowed(stage, requested, acquired, mysqlSession(connection));
            if (first && stage == Stage.PURCHASE_READ) {
                entry.bindRead(lease.id);
            }
            return (Connection) Proxy.newProxyInstance(Connection.class.getClassLoader(),
                    new Class<?>[] { Connection.class },
                    (proxy, method, args) -> onConnection(connection, lease, method, args, entry));
        });
        return (HikariDataSource) factory.getProxy();
    }

    /**
     * 读取 Connector/J 对应服务器会话号的方法。
     * @return 会话号读取方法，驱动不提供时为空
     */
    private static Method mysqlSessionMethod() {
        try {
            return Class.forName("com.mysql.cj.jdbc.JdbcConnection").getMethod("getId");
        } catch (ReflectiveOperationException unavailable) {
            return null;
        }
    }

    /**
     * 从连接的 JDBC 驱动对象读取会话号，不执行额外 SQL。
     * @param connection 当前借出的逻辑连接
     * @return MySQL 会话编号，无法关联时为负数
     */
    private static long mysqlSession(Connection connection) {
        if (SESSION_ID != null) {
            try {
                Object nativeConnection = connection.unwrap(SESSION_ID.getDeclaringClass());
                return ((Number) SESSION_ID.invoke(nativeConnection)).longValue();
            } catch (SQLException | ReflectiveOperationException unavailable) {
                // 会话编号只用于对时。
            }
        }
        return -1;
    }

    /**
     * 以 API 的稳态起点对齐分秒统计。此前借出的未归还连接仍参与秒内占用。
     * @param steadyStartNs 对照轮的稳态开始 UTC 纳秒
     * @return JVM 当前 UTC 纳秒和换算后的分秒起点
     * @throws IllegalStateException 已经设置过原点或先前汇总失败
     */
    @WriteOperation
    public Map<String, Long> start(long steadyStartNs) {
        return recorder.afterEvents(() -> setAnchor(steadyStartNs));
    }

    /**
     * 在汇总线程按事件顺序设置稳态时间原点。
     * @param steadyStartNs 评测端给出的 UTC 纳秒
     * @return 时间原点和设置时刻
     * @throws IllegalStateException 已经设置过原点
     */
    private Map<String, Long> setAnchor(long steadyStartNs) {
        if (anchor != 0) {
            throw new IllegalStateException("连接探针已记录时间原点");
        }
        anchor = steadyStartNs - epochOffset;
        return Map.of("steadyStartNs", steadyStartNs, "readAtNs", System.nanoTime() + epochOffset);
    }

    /**
     * 回传本轮借还、各秒实际占用、归还分布和限量长持有事件。
     * @return 可对齐业务回执的连接统计
     */
    @ReadOperation
    public Map<String, Object> read() {
        long requested = System.nanoTime();
        return recorder.afterEvents(() -> snapshot(Math.max(requested, latestEvent)));
    }

    /**
     * 复制已处理事件的计数，对未归还租约只补计到读取边界的占用。
     * @param now 读取发起时刻与此前已处理事件时刻的较晚者
     * @return 与后续消息更新相互独立的回执
     */
    private Map<String, Object> snapshot(long now) {
        Map<Long, EnumMap<Stage, Row>> snapshot = new TreeMap<>();
        seconds.forEach((second, stages) -> {
            EnumMap<Stage, Row> rows = new EnumMap<>(Stage.class);
            stages.forEach((stage, row) -> rows.put(stage, row.copy()));
            snapshot.put(second, rows);
        });
        if (anchor != 0) {
            for (Lease lease : active.values()) {
                addOverlap(snapshot, lease.stage, lease.acquired, now);
            }
        }
        Map<Long, List<Map<String, Object>>> samples = new TreeMap<>();
        tails.forEach((second, rows) -> samples.put(second, List.copyOf(rows)));
        Map<String, Object> result = new LinkedHashMap<>(Map.of(
                "steadyStartNs", anchor == 0 ? 0 : anchor + epochOffset, "readAtNs", now + epochOffset,
                "borrowed", borrowed, "returned", returned, "active", active.size(), "preAnchorReturns", beforeAnchor,
                "borrowFailures", borrowFailures, "holdBucketsMs", HOLD_BUCKET_MS, "seconds", snapshot, "tails",
                samples));
        result.put("recordingQueueCapacityWaits", recorder.capacityWaits());
        if (commitDetails) {
            var commits = new TreeMap<Long, Map<String, Object>>();
            commitSeconds.forEach((second, row) -> commits.put(second, Map.of(
                    "total", row.total, "slow", row.slow, "errors", row.errors,
                    "slowRetained", row.slowRetained, "samples", List.copyOf(row.samples))));
            result.put("commitDetails", Map.of("slowThresholdNs", SLOW_COMMIT_NS, "seconds", commits));
        }
        return result;
    }

    /**
     * 沿归还前仍在栈上的业务代码寻找分类，异常和未匹配调用归为未分类。
     * @return 本次逻辑借用所属阶段
     */
    private static Stage classify() {
        return CALLS.walk(frames -> frames.map(frame -> switch (frame.getClassName()) {
            case "com.bethere.purchase.MySqlPurchaseRegistrationService" ->
                frame.getMethodName().equals("replay") ? Stage.PURCHASE_READ : Stage.PURCHASE_WRITE;
            case "com.bethere.purchase.MySqlPurchaseQueryService",
                    "com.bethere.purchase.DefaultPurchaseSubmissionService" ->
                Stage.PURCHASE_READ;
            case "com.bethere.order.lock.MySqlOrderLockTransaction" -> Stage.LOCK_WRITE;
            case "com.bethere.order.lock.MySqlOrderLockService" ->
                frame.getMethodName().equals("readPositiveBuckets") ? Stage.CANDIDATES : Stage.LOCK_PREPARE;
            case "com.bethere.admission.DefaultPurchaseRateControl",
                    "com.bethere.order.lock.PendingPurchaseAgeMonitor" ->
                Stage.BACKLOG_SAMPLE;
            case "com.bethere.order.lock.MySqlPendingPurchaseRetryJob" -> Stage.RETRY;
            case "com.bethere.reservation.DefaultReservationInspectionJob" -> Stage.INSPECTION;
            case "com.bethere.session.InitialSessionEntry", "com.bethere.session.ZeroQuotaReview",
                    "com.bethere.audit.MySqlSessionAuditJob" ->
                Stage.BACKGROUND_OTHER;
            default -> Stage.UNKNOWN;
        }).filter(stage -> stage != Stage.UNKNOWN).findFirst().orElse(Stage.UNKNOWN));
    }

    /**
     * 登记一次成功借用，并按成功时刻归集借用次数和等待。
     * @param stage 业务阶段
     * @param requested 调用 getConnection 的单调时刻
     * @param acquired 成功返回的单调时刻
     * @param session MySQL 会话编号，未知时为负数
     * @return 本次借用记录
     */
    private Lease borrowed(Stage stage, long requested, long acquired, long session) {
        Lease lease = new Lease(leaseIds.incrementAndGet(), stage, requested, acquired, session, REQUEST.get());
        recorder.record(() -> recordBorrow(lease));
        return lease;
    }

    /**
     * 登记已借出的租约。借用线程可以在此事件处理前继续执行 JDBC 调用。
     * @param lease 携带原始请求身份和借用边界的租约
     */
    private void recordBorrow(Lease lease) {
        latestEvent = Math.max(latestEvent, lease.acquired);
        borrowed++;
        active.put(lease.id, lease);
        if (anchor != 0) {
            Row row = row(seconds, second(lease.acquired), lease.stage);
            row.borrowed++;
            row.waitNs += lease.acquired - lease.requested;
        }
    }

    /**
     * 记录归还、提交和库存更新，开启专项诊断时为采样锁票语句关联物理会话。
     * @param connection Hikari 返回的逻辑连接
     * @param lease 本次借用记录
     * @param method 调用的连接方法
     * @param args 实际参数
     * @param entry 该连接在已采样的入口线程上借出时保存的记录，其他连接为空
     * @return 原有 JDBC 返回值或库存语句代理
     * @throws Throwable JDBC 调用抛出的原异常
     */
    private Object onConnection(Connection connection, Lease lease, Method method, Object[] args,
            PurchaseEntryProbe entry)
            throws Throwable {
        String name = method.getName();
        if (entry != null && lease.stage == Stage.PURCHASE_READ && entry == PurchaseEntryProbe.current()) {
            entry.beforeJdbc(lease.id, name);
        }
        if (name.equals("close")) {
            try {
                return invoke(connection, method, args);
            } finally {
                long released = System.nanoTime();
                Context logContext = released - lease.acquired >= 100_000_000L ? Context.current() : null;
                recorder.record(() -> finished(lease, released, logContext));
            }
        }
        if (name.equals("commit")) {
            long start = System.nanoTime();
            boolean succeeded = false;
            try {
                Object result = invoke(connection, method, args);
                succeeded = true;
                return result;
            } finally {
                Interval commit = new Interval(start, System.nanoTime());
                boolean success = succeeded;
                SpanContext http = commitDetails && entry != null && lease.stage == Stage.PURCHASE_WRITE
                        && entry == PurchaseEntryProbe.current() ? entry.contextFor(lease.request) : null;
                String thread = Thread.currentThread().getName();
                recorder.record(() -> recordCommit(lease, commit, success, http, thread));
            }
        }
        Object result = invoke(connection, method, args);
        if (name.equals("prepareStatement") && lease.stage == Stage.LOCK_WRITE
                && args[0] instanceof String sql && sql.stripLeading().startsWith("UPDATE inventory_bucket")) {
            return Proxy.newProxyInstance(PreparedStatement.class.getClassLoader(),
                    new Class<?>[] { PreparedStatement.class },
                    (proxy, op, values) -> {
                        if (!op.getName().startsWith("execute")) {
                            return invoke(result, op, values);
                        }
                        long start = System.nanoTime();
                        try {
                            return invoke(result, op, values);
                        } finally {
                            Interval update = new Interval(start, System.nanoTime());
                            recorder.record(() -> lease.stock.add(update));
                        }
                    });
        }
        if (lockSqlDetails && name.equals("prepareStatement") && result instanceof PreparedStatement statement
                && lease.request != null && (lease.stage == Stage.LOCK_PREPARE || lease.stage == Stage.LOCK_WRITE)) {
            return LockSqlProbe.wrap(statement, (String) args[0], lease.stage == Stage.LOCK_PREPARE,
                    lease.session, lease.request, lease.id);
        }
        return result;
    }

    /**
     * 将代理调用通过 JDBC 对象执行并保留异常类型。
     * @param delegate JDBC 原对象
     * @param method 反射获得的方法
     * @param args 原调用参数
     * @return 原调用结果
     * @throws Throwable JDBC 原异常或反射访问失败
     */
    private static Object invoke(Object delegate, Method method, Object[] args) throws Throwable {
        try {
            return method.invoke(delegate, args);
        } catch (InvocationTargetException failure) {
            throw failure.getCause();
        }
    }

    /**
     * 完成归还统计，每个逻辑连接最多结算一次。
     * @param lease 成功借出的连接
     * @param released 归还完成的单调时刻
     * @param logContext 长持有连接归还时的 OTel 上下文，短持有为空
     */
    private void finished(Lease lease, long released, Context logContext) {
        if (active.remove(lease.id) == null) {
            return;
        }
        latestEvent = Math.max(latestEvent, released);
        returned++;
        if (anchor == 0) {
            beforeAnchor++;
            return;
        }
        Row closed = row(seconds, second(released), lease.stage);
        closed.returned++;
        long hold = released - lease.acquired;
        int index = 0;
        while (index < HOLD_BUCKET_MS.length && hold > HOLD_BUCKET_MS[index] * 1_000_000L) {
            index++;
        }
        closed.histogram[index]++;
        closed.completedHoldNs += hold;
        addOverlap(seconds, lease.stage, lease.acquired, released);
        for (Interval interval : lease.commits) {
            addOperation(lease.stage, interval, true);
        }
        for (Interval interval : lease.stock) {
            addOperation(lease.stage, interval, false);
        }
        var list = tails.computeIfAbsent(second(released), second -> new ArrayList<>());
        if (logContext != null && list.size() < 12) {
            list.add(Map.of("lease", lease.id, "stage", lease.stage, "session", lease.session, "requestId",
                    lease.request == null ? "" : lease.request.toString(), "requestedNs",
                    lease.requested + epochOffset,
                    "acquiredNs", lease.acquired + epochOffset, "returnedNs", released + epochOffset,
                    "commits", utc(lease.commits), "stock", utc(lease.stock)));
            try (var scope = logContext.makeCurrent()) {
                LOGGER.atInfo().addKeyValue("event", "long_pool_lease").addKeyValue("lease", lease.id)
                        .addKeyValue("stage", lease.stage).addKeyValue("mysql_session", lease.session)
                        .addKeyValue("purchase_request_id", lease.request).log("连接长持有归还");
            }
        }
    }

    /**
     * 按实际交集分配连接持有时间。
     * @param output 目标分秒统计
     * @param stage 业务阶段
     * @param start 连接借出时刻
     * @param end 连接归还或读取时刻
     */
    private void addOverlap(Map<Long, EnumMap<Stage, Row>> output, Stage stage, long start, long end) {
        for (long sec = second(start); sec <= second(end - 1); sec++) {
            long lo = anchor + sec * SECOND;
            row(output, sec, stage).heldNs += Math.min(end, lo + SECOND) - Math.max(start, lo);
        }
    }

    /**
     * 按实际交集分配 JDBC 提交或库存更新耗时。
     * @param stage 业务阶段
     * @param operation 已结束的 JDBC 调用
     * @param commit 是否为提交调用
     */
    private void addOperation(Stage stage, Interval operation, boolean commit) {
        for (long sec = second(operation.start); sec <= second(operation.end - 1); sec++) {
            long lo = anchor + sec * SECOND;
            long elapsed = Math.min(operation.end, lo + SECOND) - Math.max(operation.start, lo);
            Row row = row(seconds, sec, stage);
            if (commit) {
                row.commitNs += elapsed;
            } else {
                row.stockNs += elapsed;
            }
        }
    }

    /**
     * 把单调时钟转换为相对稳态起点的秒序号。
     * @param at 任意单调时刻
     * @return 相对稳态起点，可为负数
     */
    private long second(long at) {
        return Math.floorDiv(at - anchor, SECOND);
    }

    /**
     * 取得指定阶段在该秒的汇总行。
     * @param output 目标统计
     * @param second 相对稳态起点秒序号
     * @param stage 业务阶段
     * @return 存在或新建的汇总行
     */
    private static Row row(Map<Long, EnumMap<Stage, Row>> output, long second, Stage stage) {
        return output.computeIfAbsent(second, ignored -> new EnumMap<>(Stage.class))
                .computeIfAbsent(stage, ignored -> new Row());
    }

    /**
     * 转换长持有样本的 JDBC 调用时间。
     * @param intervals 该连接内的调用区间
     * @return 每个调用的 UTC 起止纳秒
     */
    private List<List<Long>> utc(List<Interval> intervals) {
        return intervals.stream().map(i -> List.of(i.start + epochOffset, i.end + epochOffset)).toList();
    }

    /**
     * 统计每次 JDBC 提交，保留慢提交、每阶段每秒首笔普通提交及诊断轮采样购票的受理写。
     * @param lease 发生提交的借用记录
     * @param commit JDBC 调用在 JVM 单调时钟上的区间
     * @param succeeded JDBC 调用是否正常返回
     * @param http 需要独立保留的购票入口 span，其他提交为空
     * @param thread 执行本次 JDBC 提交的业务线程名
     */
    private void recordCommit(Lease lease, Interval commit, boolean succeeded, SpanContext http, String thread) {
        latestEvent = Math.max(latestEvent, commit.end);
        lease.commits.add(commit);
        if (!commitDetails || anchor == 0) {
            return;
        }
        CommitSecond row = commitSeconds.computeIfAbsent(second(commit.end), ignored -> new CommitSecond());
        row.total++;
        if (!succeeded) {
            row.errors++;
        }
        boolean slow = commit.end - commit.start >= SLOW_COMMIT_NS;
        if (slow) {
            row.slow++;
            if (row.slowRetained >= SLOW_COMMIT_LIMIT && http == null) {
                return;
            }
            row.slowRetained++;
        } else if (row.normal.putIfAbsent(lease.stage, Boolean.TRUE) != null && http == null) {
            return;
        }
        Map<String, Object> sample = Map.of("lease", lease.id, "ordinal", lease.commits.size(), "stage", lease.stage,
                "session", lease.session, "requestId", lease.request == null ? "" : lease.request.toString(),
                "startNs", commit.start + epochOffset, "endNs", commit.end + epochOffset,
                "succeeded", succeeded, "slow", slow, "thread", thread);
        if (http != null) {
            sample = new LinkedHashMap<>(sample);
            sample.put("entryTrace", http.getTraceId());
            sample.put("entrySpan", http.getSpanId());
        }
        row.samples.add(sample);
    }

    /** 单秒内的提交总数与限量样本。 */
    private static final class CommitSecond {
        /** JDBC 提交调用次数。 */
        private long total;
        /** 达到慢阈值的提交数。 */
        private long slow;
        /** JDBC 抛出异常的提交数。 */
        private long errors;
        /** 已保存明细的慢提交数。 */
        private int slowRetained;
        /** 已留普通样本的业务阶段。 */
        private final EnumMap<Stage, Boolean> normal = new EnumMap<>(Stage.class);
        /** 保留的普通与慢提交明细。 */
        private final List<Map<String, Object>> samples = new ArrayList<>();

        /** 初始化本秒的计数与样本。 */
        private CommitSecond() {
        }
    }

    /** 统计使用的固定业务阶段。 */
    private enum Stage {
        PURCHASE_READ, PURCHASE_WRITE, LOCK_PREPARE, CANDIDATES, LOCK_WRITE, BACKLOG_SAMPLE, RETRY, INSPECTION, BACKGROUND_OTHER, CHECK_IN, UNKNOWN
    }

    /**
     * 一次逻辑连接借用，JDBC 区间列表只由汇总线程写入和读取。
     * @param id 本轮借用序号
     * @param stage 业务阶段
     * @param requested 发起借用时刻
     * @param acquired 成功借出时刻
     * @param session MySQL 会话编号
     * @param request 可取得的业务原号
     * @param commits 提交区间
     * @param stock 库存更新区间
     */
    private record Lease(long id, Stage stage, long requested, long acquired, long session, UUID request,
            List<Interval> commits, List<Interval> stock) {
        /**
         * 建立借用记录，调用区间初始为空。
         * @param id 借用序号
         * @param stage 业务阶段
         * @param requested 发起借用时刻
         * @param acquired 成功借出时刻
         * @param session MySQL 会话编号
         * @param request 可取得的业务原号
         */
        private Lease(long id, Stage stage, long requested, long acquired, long session, UUID request) {
            this(id, stage, requested, acquired, session, request, new ArrayList<>(2), new ArrayList<>(1));
        }
    }

    /**
     * JDBC 调用的单调时间区间。
     * @param start 开始时刻
     * @param end 结束时刻
     */
    private record Interval(long start, long end) {
    }

    /** 单阶段在一秒内的计量汇总。 */
    public static final class Row {
        /** 成功借出事件数。 */
        public long borrowed;
        /** 归还事件数。 */
        public long returned;
        /** 所有成功借出事件的借用等待和。 */
        public long waitNs;
        /** 实际落入本秒的持有时长。 */
        public long heldNs;
        /** 在本秒归还连接的完整持有时间和。 */
        public long completedHoldNs;
        /** 落入本秒的 JDBC 提交耗时。 */
        public long commitNs;
        /** 落入本秒的库存更新调用耗时。 */
        public long stockNs;
        /** 在本秒归还连接的持有分布。 */
        public long[] histogram = new long[HOLD_BUCKET_MS.length + 1];

        /**
         * 复制已有读数，避免序列化期间并发变化。
         * @return 与原统计独立的副本
         */
        private Row copy() {
            Row row = new Row();
            row.borrowed = borrowed;
            row.returned = returned;
            row.waitNs = waitNs;
            row.heldNs = heldNs;
            row.completedHoldNs = completedHoldNs;
            row.commitNs = commitNs;
            row.stockNs = stockNs;
            row.histogram = Arrays.copyOf(histogram, histogram.length);
            return row;
        }
    }
}
