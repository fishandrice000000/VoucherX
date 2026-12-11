package com.bethere.eval;

import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import com.bethere.payment.PaymentConfirmed;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Profile;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;
import tools.jackson.databind.json.JsonMapper;

/** 隔离试次的目标名册、有限等待屏障和逐行证据。未同时选择 test 环境与实验开关时不注册。 */
@Component
@Profile("test")
@ConditionalOnProperty(name = "bethere.eval.probes", havingValue = "true")
public final class ExperimentProbe {
    /** 单行 JSON 的固定日志标记供回收器提取原件。 */
    private static final Logger LOG = LoggerFactory.getLogger(ExperimentProbe.class);
    /** 启动后共享的 JSON 序列化器。 */
    private static final JsonMapper JSON = JsonMapper.builder().build();
    /** 预先登记的故障种类和真实业务号。 */
    private final Map<String, Set<String>> targets = new ConcurrentHashMap<>();
    /** 已成功注入的首投，重复回调不重复注入。 */
    private final Set<String> skipped = ConcurrentHashMap.newKeySet();
    /** 按购票原号隔离八路重提与消费者放行。 */
    private final Map<String, Gate> gates = new ConcurrentHashMap<>();
    /** 同步 HTTP 线程上的动作与重提标志。 */
    private final ThreadLocal<Arrival> http = new ThreadLocal<>();
    /** 当前正在执行的前置主库读取原因。 */
    private final ThreadLocal<Read> read = new ThreadLocal<>();
    /** 用已提交的原单映射支付通知与出票的独立故障目标。 */
    private final JdbcClient db;
    /** 基线档逐笔点查原号和场次。 */
    public final boolean frontReads;
    /** 仅旁路 Redis 故障的 POST 和 GET 主库预算。 */
    public final boolean fallbackBypass;

    /**
     * 读取本场启动开关。
     * @param db 本场隔离的平台主库
     * @param frontReads 是否逐笔前置查库
     * @param fallbackBypass 是否旁路两路故障预算
     */
    public ExperimentProbe(JdbcClient db, @Value("${bethere.eval.front-reads:false}") boolean frontReads,
            @Value("${bethere.eval.fallback-bypass:false}") boolean fallbackBypass) {
        this.db = db;
        this.frontReads = frontReads;
        this.fallbackBypass = fallbackBypass;
        event("probe_ready", "frontReads", frontReads, "fallbackBypass", fallbackBypass);
    }

    /**
     * 用同一条记录保存本 JVM 的单调时刻和 UTC 对时点。
     * @param event 发生的业务或计量事件
     * @param fields 成对的字段名与字段值
     */
    public void event(String event, Object... fields) {
        long mono = System.nanoTime();
        Instant now = Instant.now();
        var row = new LinkedHashMap<String, Object>();
        row.put("event", event);
        row.put("monoNs", mono);
        row.put("atNs", now.getEpochSecond() * 1_000_000_000L + now.getNano());
        row.put("time", now.toString());
        for (int i = 0; i < fields.length; i += 2) {
            row.put((String) fields[i], fields[i + 1]);
        }
        LOG.info("BETHERE_EVAL {}", JSON.writeValueAsString(row));
    }

    /**
     * 登记限定原号的注入；相同名册可重复提交。
     * @param action 屏障或故障种类
     * @param ids 目标购票原号清单
     */
    public void register(String action, List<UUID> ids) {
        if (!Set.of("pause-lock", "lose-reservation", "skip-lock", "skip-outbox", "lose-outbox-ack", "block-issue")
                .contains(action)
                || ids == null || ids.isEmpty() || ids.size() > 10000) {
            throw new IllegalArgumentException("无效的试次目标名单");
        }
        var set = targets.computeIfAbsent(action, key -> ConcurrentHashMap.newKeySet());
        for (var id : ids) {
            if ("pause-lock".equals(action)) {
                gates.computeIfAbsent(id.toString(), key -> new Gate());
            }
            set.add(id.toString());
        }
    }

    /**
     * 判断原号是否在指定名册。
     * @param action 注入种类
     * @param id 原号
     * @return 已登记时为真
     */
    public boolean targets(String action, Object id) {
        return targets.getOrDefault(action, Set.of()).contains(id.toString());
    }

    /**
     * 只跳过目标消息的首次入队；后台到期路径不经过这里。
     * @param kind 业务消息标签
     * @param id 原消息业务键
     * @return 已命中首次漏投窗口时为真
     */
    public boolean skipFirst(String kind, String id) {
        String action = switch (kind) {
            case "LOCK_ORDER" -> "skip-lock";
            case PaymentConfirmed.TAG -> "skip-outbox";
            default -> "";
        };
        if (!targets.containsKey(action)) {
            return false;
        }
        String source = PaymentConfirmed.TAG.equals(kind) ? db
                .sql("""
                        SELECT BIN_TO_UUID(o.purchase_request_id) FROM ticket_payment_outbox x JOIN ticket_order o ON o.id=x.order_id
                        WHERE x.event_id=?
                        """)
                .param(id).query(String.class).optional().orElse("") : id;
        if (targets(action, source) && skipped.add(kind + ":" + id)) {
            event("first_skipped", "kind", kind, "businessId", id, "requestId", source);
            return true;
        }
        return false;
    }

    /**
     * 模拟 Broker 已存储但发布状态未落库，以验证重新发送沿用同一消息键。
     * @param orderId 原票务订单
     * @param eventId 支付事件标识
     * @return 本次首次发送的确认是否应丢弃
     */
    public boolean dropOutboxAck(long orderId, String eventId) {
        return eventTarget("lose-outbox-ack", orderId, eventId);
    }

    /**
     * 仅拦截 MQ 出票入口，让付款成功且消息已发布的订单改由独立履约巡检恢复。
     * @param orderId 原票务订单
     * @param eventId 支付事件标识
     * @return 是否要求 Broker 对本次消费重试
     */
    public boolean blockIssue(long orderId, String eventId) {
        return eventTarget("block-issue", orderId, eventId);
    }

    /**
     * 将原购票号关联到付款事件并留存一次行为证据。
     * @param action 本次注入类型
     * @param orderId 原票务订单
     * @param eventId 支付事件标识
     * @return 原号是否命中注入
     */
    private boolean eventTarget(String action, long orderId, String eventId) {
        if (!targets.containsKey(action)) {
            return false;
        }
        String request = db.sql("SELECT BIN_TO_UUID(purchase_request_id) FROM ticket_order WHERE id=?")
                .param(orderId).query(String.class).optional().orElse("");
        if (!targets(action, request)) {
            return false;
        }
        if (skipped.add(action + ":" + eventId)) {
            event("payment_fault", "action", action, "eventId", eventId, "orderId", orderId, "requestId", request);
        }
        if ("block-issue".equals(action)) {
            return db.sql("SELECT status='PAID_PENDING_ISSUE' FROM ticket_order WHERE id=?")
                    .param(orderId).query(Boolean.class).single();
        }
        return true;
    }

    /**
     * 保存驱动实际提交的动作编号，使完成、真实业务处理与服务端收件可配对。
     * @param actionId 独立动作号
     * @param repeat 是否为额外的同号 POST
     * @param method 实际请求方法
     * @param path 实际请求路径
     */
    public void arrived(String actionId, boolean repeat, String method, String path) {
        http.set(new Arrival(actionId, repeat));
        event("http_received", "actionId", actionId, "method", method, "path", path);
    }

    /**
     * 记录请求退出的状态并清除线程绑定。
     * @param status 实际 HTTP 状态
     * @param method 实际请求方法
     * @param path 实际请求路径
     * @param suspended 当前线程已交出请求，结束事件交给恢复分派的线程
     */
    public void finished(int status, String method, String path, boolean suspended) {
        var arrival = http.get();
        http.remove();
        if (!suspended) {
            event("http_finished", "actionId", arrival.actionId(), "method", method, "path", path, "status", status);
        }
    }

    /**
     * 汇合同号的八个重提，然后独立记录真实同步调用区间。
     * @param <T> 业务返回值类型
     * @param id 已解析的真实原号
     * @param work 业务入口
     * @return 原业务答复
     */
    public <T> T submission(UUID id, Supplier<T> work) {
        var arrival = http.get();
        var gate = gates.get(id.toString());
        if (arrival == null || !arrival.repeat() || gate == null) {
            return work.get();
        }
        Object[] fields = { "requestId", id, "actionId", arrival.actionId() };
        event("repeat_entry_start", fields);
        gate.arrivals.countDown();
        if (!await(gate.arrivals, 1000)) {
            event("repeat_timeout", fields);
        }
        event("repeat_processing_start", fields);
        try {
            return work.get();
        } finally {
            event("repeat_processing_end", fields);
            event("repeat_entry_end", fields);
        }
    }

    /**
     * 在领取数据库连接前计时等待驱动放行。
     * @param id 消息中的原号
     */
    public void waitLock(UUID id) {
        var gate = gates.get(id.toString());
        if (gate != null) {
            event("lock_wait", "requestId", id);
            event(await(gate.release, 2500) ? "lock_released" : "lock_wait_timeout", "requestId", id);
        }
    }

    /**
     * 明确释放已登记的锁票消费者。
     * @param id 完成重提的原号
     */
    public void release(UUID id) {
        var gate = gates.get(id.toString());
        if (gate == null) {
            throw new IllegalArgumentException("原号未登记锁票屏障");
        }
        event("lock_release_requested", "requestId", id);
        gate.release.countDown();
    }

    /**
     * 仅绑定可能实际发起主库点查的业务段。
     * @param <T> 查询结果类型
     * @param <E> 原查询可声明的异常类型
     * @param requestId 本次 HTTP 购票原号
     * @param reason 点查场次、原号或本人另一原号的原因
     * @param operation 实际业务方法
     * @return 业务方法的结果
     * @throws E 原业务查询失败
     */
    public <T, E extends Exception> T read(UUID requestId, String reason, Query<T, E> operation) throws E {
        var before = read.get();
        read.set(new Read(requestId, reason));
        try {
            return operation.get();
        } finally {
            if (before == null) {
                read.remove();
            } else {
                read.set(before);
            }
        }
    }

    /** @return 当前真实 SQL 处于已绑定的购票入口查询时为真 */
    boolean inEntryRead() {
        return read.get() != null;
    }

    /**
     * MyBatis 即将执行真实查询时计数，同次读取订单详情的 SQL 独立列出。
     * @param sql 即将执行的预编译 SQL
     */
    void sql(String sql) {
        var step = read.get();
        if (step == null) {
            return;
        }
        String compact = sql.strip().replaceAll("\\s+", " ").toLowerCase(java.util.Locale.ROOT);
        String table = compact.contains(" from ticket_session ") ? "ticket_session"
                : compact.contains(" from ticket_order ") ? "ticket_order" : "detail";
        event("entry_sql", "actionId", http.get() == null ? null : http.get().actionId(), "requestId", step.id(),
                "reason", step.reason(), "statement", table);
    }

    /**
     * 有限等待并保留中断标志。
     * @param latch 等待的屏障
     * @param millis 等待上限
     * @return 完成汇合或放行时为真
     */
    private static boolean await(CountDownLatch latch, long millis) {
        try {
            return latch.await(millis, TimeUnit.MILLISECONDS);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            return false;
        }
    }

    /**
     * 可保留原查询受检异常的回调。
     * @param <T> 查询结果
     * @param <E> 业务异常
     */
    @FunctionalInterface
    public interface Query<T, E extends Exception> {
        /**
         * 执行真实读取。
         * @return 原查询结果
         * @throws E 原查询失败
         */
        T get() throws E;
    }

    /** 单个已登记原号的八路入口与消费者放行状态。 */
    private static final class Gate {
        /** 八路均抵达后可开始真实调用。 */
        private final CountDownLatch arrivals = new CountDownLatch(8);
        /** 驱动收齐八份回执后放行。 */
        private final CountDownLatch release = new CountDownLatch(1);
    }

    /**
     * 当前 HTTP 调用携带的驱动身份。
     * @param actionId 驱动动作号
     * @param repeat 额外同号 POST 标志
     */
    private record Arrival(String actionId, boolean repeat) {
    }

    /**
     * 当前业务线程进行前置点查的原因。
     * @param id 本次购票原号
     * @param reason 查询原因
     */
    private record Read(UUID id, String reason) {
    }
}
