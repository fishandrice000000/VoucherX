package com.bethere.payment;

import static com.bethere.payment.ChannelProtocol.*;
import java.math.BigDecimal;
import java.time.Duration;
import java.util.Objects;
import java.util.UUID;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.server.ResponseStatusException;
import com.bethere.order.OrderInventoryReturn;

/** 以票务订单行锁串行化付款意图、收款、取消和已确认关单。跨服务调用由事务外的调度器执行。 */
@Service
public class PaymentLedger {
    /** 平台普通连接池。 */
    private final JdbcClient db;
    /** 原桶单次归还事务。 */
    private final OrderInventoryReturn inventory;
    /** 与资金更新在同一事务登记的事件。 */
    private final PaymentOutbox outbox;
    /** 可能发出命令后的首次查单间隔。 */
    private final BigDecimal verifyDelay;
    /** 已付待出票首检间隔。 */
    private final BigDecimal issueDelay;
    /** 入场截止之前最早开始主动恢复的提前量。 */
    private final BigDecimal issueLead;
    /** 读取原单与当前支付尝试的快照。 */
    private static final String SNAPSHOT = """
            SELECT o.id AS order_id,o.account_id,o.price_cents AS amount_cents,o.payment_deadline AS deadline,
            o.status,o.locked_at,p.payment_id,COALESCE(p.possibly_sent,FALSE) AS possibly_sent,
            CONVERT(p.current_attempt USING utf8mb4) AS attempt_id,a.status AS attempt_status,
            p.transaction_id,p.next_verify_at FROM ticket_order o LEFT JOIN ticket_payment p ON p.order_id=o.id
            LEFT JOIN ticket_payment_attempt a ON a.payment_id=p.payment_id AND a.attempt_id=p.current_attempt WHERE o.id=? AND o.source_bucket_no IS NOT NULL
            """;

    /** 连接订单、库存和普通池数据源。
     * @param db 平台主库
     * @param inventory 同事务的原桶归还服务
     * @param settings 主动核实参数
     * @param outbox 保存已确认实收事件
     * @param issueDelay 首次出票检查延时
     * @param issueLead 临近入场截止提前检查的时间
     */
    public PaymentLedger(JdbcClient db, OrderInventoryReturn inventory, PaymentSettings settings, PaymentOutbox outbox,
            @Value("${bethere.recovery.issue-ticket.first-check-delay}") Duration issueDelay,
            @Value("${bethere.recovery.issue-ticket.deadline-lead}") Duration issueLead) {
        this.db = db;
        this.inventory = inventory;
        this.outbox = outbox;
        this.verifyDelay = seconds(settings.reconcile().firstCheckDelay(),
                "bethere.payment.reconcile.first-check-delay");
        this.issueDelay = seconds(issueDelay, "bethere.recovery.issue-ticket.first-check-delay");
        this.issueLead = seconds(issueLead, "bethere.recovery.issue-ticket.deadline-lead");
    }

    /** 将正的配置时长转为可用于主库截止计算的精确秒。
     * @param value 时长
     * @param key 生效配置键
     * @return 十进制秒
     */
    static BigDecimal seconds(Duration value, String key) {
        if (!value.isPositive()) {
            throw new IllegalArgumentException(key + " 必须为正");
        }
        return BigDecimal.valueOf(value.getSeconds()).add(BigDecimal.valueOf(value.getNano(), 9));
    }

    /**
     * 当前订单及其付款意图、已确认交易。
     * @param orderId 票务订单
     * @param accountId 订单观众
     * @param amountCents 固化金额
     * @param deadline 付款截止
     * @param status 履约状态
     * @param lockedAt 锁票时刻
     * @param paymentId 唯一支付单
     * @param possiblySent 是否曾可能发出付款
     * @param attemptId 当前尝试
     * @param attemptStatus 当前尝试的已知进度
     * @param transactionId 已确认收款号
     * @param nextVerifyAt 下次主动核实时刻
     */
    public record Order(long orderId, long accountId, long amountCents, BigDecimal deadline, String status,
            BigDecimal lockedAt,
            String paymentId, boolean possiblySent, String attemptId, String attemptStatus, String transactionId,
            BigDecimal nextVerifyAt) {
        /** 提取不可变渠道字段。
         * @return 原票务订单、金额和绝对截止
         */
        Binding binding() {
            return new Binding(orderId, amountCents, deadline);
        }

        /** 判断仍可能进入付款或关单裁决的阶段。
         * @return 未确认收款且仍有资格时为真
         */
        boolean unsettled() {
            return "AWAITING_PAYMENT".equals(status) || "PAYMENT_VERIFYING".equals(status)
                    || "CLOSE_VERIFYING".equals(status);
        }
    }

    /**
     * 用户在本次请求上查到的原付款尝试结果。
     * @param orderId 原订单号
     * @param paymentId 原支付单号
     * @param attemptId 重放的尝试号或正在核实的原号
     * @param attemptStatus 该次尝试的独立结果
     * @param orderStatus 原订单当前状态
     * @param transactionId 本次尝试已知的实收交易号，明确失败或尚未知时为空
     */
    public record Progress(long orderId, String paymentId, String attemptId, String attemptStatus, String orderStatus,
            String transactionId) {
        /**
         * 只有同号未发出或结果未知的请求可以再次访问渠道。
         * @param attempted 用户本次提交的尝试号
         * @return 本次请求允许继续检查发送条件时为真
         */
        boolean sendable(String attempted) {
            return Objects.equals(attempted, attemptId)
                    && ("NOT_SENT".equals(attemptStatus) || "SENT_UNKNOWN".equals(attemptStatus));
        }
    }

    /** 对单笔原单加锁，再读取该事务中最新的支付与尝试。
     * @param orderId 原订单号
     * @return 行锁保护的原订单
     */
    Order lock(long orderId) {
        if (db.sql("SELECT id FROM ticket_order WHERE id=? AND source_bucket_no IS NOT NULL FOR UPDATE").param(orderId)
                .query(Long.class).optional()
                .isEmpty()) {
            throw new ResponseStatusException(HttpStatus.NOT_FOUND);
        }
        return snapshot(orderId);
    }

    /** 读取原订单当前进度。
     * @param orderId 原订单号
     * @return 订单和支付快照
     */
    Order snapshot(long orderId) {
        return db.sql(SNAPSHOT).param(orderId).query(Order.class).single();
    }

    /** 查原 P 的登记订单，不信任 HTTP 提供的归属。
     * @param p 渠道支付号
     * @return 所属原订单，无匹配时为空
     */
    Long orderFor(String p) {
        return db.sql("SELECT order_id FROM ticket_payment WHERE payment_id=?").param(p).query(Long.class).optional()
                .orElse(null);
    }

    /** 对来访账号核对归属。
     * @param o 已锁定的订单
     * @param actor 已认证账号
     */
    private void owner(Order o, long actor) {
        if (o.accountId() != actor) {
            throw new ResponseStatusException(HttpStatus.NOT_FOUND);
        }
    }

    /** 按订单保存本次意图；未知旧尝试阻止用新号重开。
     * @param orderId 原订单号
     * @param actor 认证账号
     * @param a 客户端尝试号
     * @return 可尝试发出或已保存的进度
     */
    @Transactional(isolation = org.springframework.transaction.annotation.Isolation.READ_COMMITTED)
    public Progress prepare(long orderId, long actor, String a) {
        if (!ChannelProtocol.validAttempt(a)) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST);
        }
        Order o = lock(orderId);
        owner(o, actor);
        return register(o, a);
    }

    /**
     * 已登记的原尝试及本次能否发起扣款。
     * @param progress 登记或重放的进度
     * @param binding 允许发送时的订单绑定，不能发送时为空
     */
    public record Dispatch(Progress progress, Binding binding) {
    }

    /**
     * 已取得渠道调用许可时，在同一个原单锁下完成登记和发送标记。返回后事务已提交，调用方才能访问渠道。
     * @param orderId 原订单号
     * @param actor 本人账号
     * @param a 付款尝试号
     * @return 允许发送的原单绑定或已登记的进度
     */
    @Transactional(isolation = org.springframework.transaction.annotation.Isolation.READ_COMMITTED)
    public Dispatch prepareAndMark(long orderId, long actor, String a) {
        if (!ChannelProtocol.validAttempt(a)) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST);
        }
        Order o = lock(orderId);
        owner(o, actor);
        Progress ready = register(o, a);
        if (!ready.sendable(a) || !("AWAITING_PAYMENT".equals(o.status()) || "PAYMENT_VERIFYING".equals(o.status()))
                || !beforeDeadline(o)) {
            return new Dispatch(ready, null);
        }
        recordSending(orderId, ready.paymentId(), a);
        return new Dispatch(new Progress(orderId, ready.paymentId(), a, "SENT_UNKNOWN", "PAYMENT_VERIFYING", null),
                o.binding());
    }

    /**
     * 根据平台已提交事实核实开路时本次请求，保留原尝试及其结果。
     * @param id 原订单号
     * @param actor 来访账号
     * @param attempt 本次尝试号
     * @return 已提交的尝试，或可以稍后发起的未登记尝试
     */
    @Transactional(readOnly = true, isolation = org.springframework.transaction.annotation.Isolation.REPEATABLE_READ)
    public Progress inspectWithoutSending(long id, long actor, String attempt) {
        if (!ChannelProtocol.validAttempt(attempt)) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST);
        }
        var order = db.sql(SNAPSHOT).param(id).query(Order.class).optional()
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND));
        owner(order, actor);
        Progress known = inspect(order, attempt);
        return known != null ? known : new Progress(id, order.paymentId(), attempt, "NOT_SENT", order.status(), null);
    }

    /**
     * 根据一致的订单快照查原尝试并确定能否登记新尝试。
     * @param order 本人订单快照
     * @param attempt 来访尝试号
     * @return 已保存或不可用的进度，可以登记新尝试时为空
     */
    private Progress inspect(Order order, String attempt) {
        String p = order.paymentId();
        if (p != null) {
            String known = attemptStatus(p, attempt);
            if (known != null) {
                return progress(order, attempt, known);
            }
            if (order.attemptId() != null && !"DECLINED".equals(order.attemptStatus())) {
                return progress(order, order.attemptId(), order.attemptStatus());
            }
        }
        if (!"AWAITING_PAYMENT".equals(order.status()) || !beforeDeadline(order)) {
            return new Progress(order.orderId(), p, attempt, "UNAVAILABLE", order.status(), null);
        }
        return null;
    }

    /**
     * 按已锁定的订单检查原尝试，只有首次付款或前次明确拒付才建立新尝试。
     * @param o 本人订单快照
     * @param a 来访尝试号
     * @return 当前应处理的原尝试进度
     */
    private Progress register(Order o, String a) {
        Progress known = inspect(o, a);
        if (known != null) {
            return known;
        }
        long orderId = o.orderId();
        String p = o.paymentId();
        if (p == null) {
            p = UUID.randomUUID().toString();
            db.sql("INSERT INTO ticket_payment(payment_id,order_id,amount_cents,deadline) VALUES(?,?,?,?)")
                    .params(p, orderId, o.amountCents(), o.deadline()).update();
        }
        db.sql("INSERT INTO ticket_payment_attempt(payment_id,attempt_id,status,created_at) VALUES(?,?,'NOT_SENT',UNIX_TIMESTAMP(NOW(6)))")
                .params(p, a).update();
        db.sql("UPDATE ticket_payment SET current_attempt=? WHERE payment_id=?").params(a, p).update();
        return new Progress(orderId, p, a, "NOT_SENT", o.status(), null);
    }

    /** 刚要调用渠道时写入可能已发出的不可逆证据，并登记查单起点。
     * @param orderId 原订单号
     * @param a 准备发送的原尝试
     * @return 可以发送的原单快照，取消或过期时为空
     */
    @Transactional(isolation = org.springframework.transaction.annotation.Isolation.READ_COMMITTED)
    public Order markSending(long orderId, String a) {
        Order o = lock(orderId);
        if (!Objects.equals(a, o.attemptId())
                || !("AWAITING_PAYMENT".equals(o.status()) || "PAYMENT_VERIFYING".equals(o.status()))
                || !("NOT_SENT".equals(o.attemptStatus()) || "SENT_UNKNOWN".equals(o.attemptStatus()))
                || !beforeDeadline(o)) {
            return null;
        }
        recordSending(orderId, o.paymentId(), a);
        return o;
    }

    /**
     * 在持有订单行锁的事务中写入查单起点和不可逆的可能发送标记。
     * @param orderId 原订单
     * @param paymentId 注册支付号
     * @param a 本次尝试
     */
    private void recordSending(long orderId, String paymentId, String a) {
        db.sql("UPDATE ticket_payment SET possibly_sent=TRUE,next_verify_at=COALESCE(next_verify_at,UNIX_TIMESTAMP(NOW(6))+?) WHERE payment_id=?")
                .params(verifyDelay, paymentId).update();
        db.sql("UPDATE ticket_payment_attempt SET status='SENT_UNKNOWN' WHERE payment_id=? AND attempt_id=?")
                .params(paymentId, a).update();
        db.sql("UPDATE ticket_order SET status='PAYMENT_VERIFYING' WHERE id=?").param(orderId).update();
    }

    /** 向观众返回指定原尝试的持久结果。
     * @param id 订单号
     * @param a 用户请求的尝试
     * @return 平台支付单、实际尝试及已提交进度
     */
    Progress progress(long id, String a) {
        Order o = snapshot(id);
        String state = o.paymentId() == null ? null : attemptStatus(o.paymentId(), a);
        return state == null ? progress(o, o.attemptId(), o.attemptStatus()) : progress(o, a, state);
    }

    /**
     * 使用同一次订单快照补齐指定尝试的实收事实。
     * @param o 已取得的原订单快照
     * @param selected 所选的原尝试
     * @param state 已提交的尝试状态
     * @return 对应尝试和订单的进度
     */
    private Progress progress(Order o, String selected, String state) {
        String transaction = null;
        if (o.paymentId() != null && selected != null) {
            transaction = db.sql(
                    "SELECT reported_transaction FROM ticket_payment_attempt WHERE payment_id=? AND attempt_id=? AND reported_transaction IS NOT NULL")
                    .params(o.paymentId(), selected).query(String.class).optional().orElse(null);
        }
        return new Progress(o.orderId(), o.paymentId(), selected, state, o.status(), transaction);
    }

    /** 核对可继续发起渠道收款的绝对时刻。
     * @param o 原订单
     * @return 仍在付款期限内时为真
     */
    private boolean beforeDeadline(Order o) {
        return db.sql("SELECT UNIX_TIMESTAMP(NOW(6)) < ?").param(o.deadline()).query(Boolean.class).single();
    }

    /** 查回某次历史尝试的独立事实。
     * @param p 支付单
     * @param a 尝试号
     * @return 已登记状态，查无时为空
     */
    private String attemptStatus(String p, String a) {
        return db.sql("SELECT status FROM ticket_payment_attempt WHERE payment_id=? AND attempt_id=?")
                .params(p, a).query(String.class).optional().orElse(null);
    }

    /** 入口取消与到期扫描共用同一原单裁决。
     * @param id 原订单
     * @param actor 主动取消的账号，后台到期扫描为空
     * @return 已提交的状态
     */
    @Transactional(isolation = org.springframework.transaction.annotation.Isolation.READ_COMMITTED)
    public String cancel(long id, Long actor) {
        Order o = lock(id);
        if (actor != null) {
            owner(o, actor);
        } else if (beforeDeadline(o)) {
            return o.status();
        }
        if (!o.unsettled() || "CLOSE_VERIFYING".equals(o.status())) {
            return o.status();
        }
        if (!o.possiblySent()) {
            if (inventory.release(id, o.status(), "CLOSED")) {
                closeAttempt(o);
            }
            return "CLOSED";
        }
        db.sql("UPDATE ticket_order SET status='CLOSE_VERIFYING' WHERE id=?").param(id).update();
        db.sql("UPDATE ticket_payment SET next_verify_at=UNIX_TIMESTAMP(NOW(6)) WHERE order_id=?").param(id).update();
        return "CLOSE_VERIFYING";
    }

    /**
     * 原订单锁内形成的资金裁决，调用方须等待事务提交后再公开其中的付款进度。
     * @param applied 回执是否匹配已登记的业务事实且已处理
     * @param paid 原尝试已确认的付款进度，无确认时为空
     */
    record Settlement(boolean applied, Progress paid) {
        /** 回执不匹配或尚未核实。 */
        static final Settlement UNRESOLVED = new Settlement(false, null);
        /** 已处理拒付或关闭等非实收结果。 */
        static final Settlement APPLIED = new Settlement(true, null);
    }

    /**
     * 在原单锁保护下形成当前成功尝试的响应。
     * @param o 原订单和支付关联
     * @param s 已核对的实收事实及尝试
     * @param status 该事务提交时可见的订单状态
     * @return 已确认的资金裁决与原尝试进度
     */
    private Settlement paid(Order o, Statement s, String status) {
        return new Settlement(true, new Progress(o.orderId(), o.paymentId(), s.attemptId(), "PAID", status,
                s.transactionId()));
    }

    /**
     * 三条收款路径在原单锁下共用校验与状态推进，首次实收时原子登记支付事件。
     * @param o 已锁定原订单
     * @param s 渠道资金事实
     * @param source DIRECT、NOTICE 或 RECONCILE
     * @param noticeId 确认由回调完成时本事务提交的通知证据
     * @return 原子裁决结果，只有匹配已确认实收时包含付款进度
     */
    Settlement apply(Order o, Statement s, String source, String noticeId) {
        boolean whole = "RECONCILE".equals(source);
        if (s == null || !Objects.equals(o.paymentId(), s.paymentId()) || !s.matches(o.binding())
                || !o.possiblySent()) {
            return Settlement.UNRESOLVED;
        }
        String known = s.attemptId() == null ? null : attemptStatus(o.paymentId(), s.attemptId());
        if (!whole && (known == null || "NOT_SENT".equals(known))) {
            return Settlement.UNRESOLVED;
        }
        if (s.timelyPayment() && s.paidAt().compareTo(o.lockedAt()) >= 0) {
            if (!"PAID".equals(s.attemptResult())) {
                return Settlement.UNRESOLVED;
            }
            if (o.transactionId() != null) {
                return confirmedReceipt(o, s) ? paid(o, s, o.status()) : Settlement.UNRESOLVED;
            }
            if ("REPORTED_PAID".equals(known) && !whole) {
                int matching = db.sql("""
                        SELECT COUNT(*) FROM ticket_payment_attempt WHERE payment_id=? AND attempt_id=?
                        AND reported_transaction=? AND reported_paid_at=? AND reported_received_cents=?
                        """).params(o.paymentId(), s.attemptId(), s.transactionId(), s.paidAt(), s.receivedCents())
                        .query(Integer.class).single();
                if (matching != 1) {
                    return Settlement.UNRESOLVED;
                }
            }
            if (!"PAID".equals(s.status()) || !Objects.equals(s.attemptId(), o.attemptId()) || !o.unsettled()
                    || !("REPORTED_PAID".equals(known) || "SENT_UNKNOWN".equals(known))) {
                return Settlement.UNRESOLVED;
            }
            // 先到的冲突通知仍须查原单。只有整单核实会在同一事务中结清 VERIFY，直接回执不能抹去其查单起点。
            db.sql("""
                    UPDATE ticket_payment SET transaction_id=?,paid_at=?,received_cents=?,confirmed_at=UNIX_TIMESTAMP(NOW(6)),
                        confirmation_source=?,confirmation_notice_id=NULLIF(?,''), next_verify_at=CASE WHEN ? OR NOT EXISTS (
                            SELECT 1 FROM ticket_payment_notice WHERE payment_id=? AND status='VERIFY'
                        ) THEN NULL ELSE COALESCE(next_verify_at, UNIX_TIMESTAMP(NOW(6))) END
                    WHERE order_id=?
                    """)
                    .params(s.transactionId(), s.paidAt(), s.receivedCents(), source, Objects.toString(noticeId, ""),
                            whole,
                            o.paymentId(), o.orderId())
                    .update();
            db.sql("UPDATE ticket_payment_attempt SET status='PAID',reported_transaction=?,reported_paid_at=?,reported_received_cents=? WHERE payment_id=? AND attempt_id=?")
                    .params(s.transactionId(), s.paidAt(), s.receivedCents(), o.paymentId(), s.attemptId()).update();
            db.sql("""
                    UPDATE ticket_order o JOIN ticket_session s ON s.id=o.session_id
                    SET o.status='PAID_PENDING_ISSUE',
                        o.next_retry_at=LEAST(UNIX_TIMESTAMP(NOW(6))+?,
                            GREATEST(UNIX_TIMESTAMP(NOW(6)),s.admission_end-?))
                    WHERE o.id=?
                    """).params(issueDelay, issueLead, o.orderId()).update();
            outbox.register(s, source, noticeId);
            return paid(o, s, "PAID_PENDING_ISSUE");
        }
        if (s.confirmedClosed(whole) && closeMatches(o, s, known)) {
            if (!o.unsettled()) {
                return "CLOSED".equals(o.status()) ? Settlement.APPLIED : Settlement.UNRESOLVED;
            }
            if ("DECLINED".equals(s.attemptResult()) && "SENT_UNKNOWN".equals(known)) {
                db.sql("UPDATE ticket_payment_attempt SET status='DECLINED' WHERE payment_id=? AND attempt_id=?")
                        .params(o.paymentId(), s.attemptId()).update();
            }
            inventory.release(o.orderId(), o.status(), "CLOSED");
            db.sql("UPDATE ticket_payment SET next_verify_at=NULL WHERE payment_id=?").param(o.paymentId()).update();
            closeAttempt(o);
            return Settlement.APPLIED;
        }
        if ("OPEN".equals(s.status()) && "DECLINED".equals(s.attemptResult())
                && ("SENT_UNKNOWN".equals(known) || "DECLINED".equals(known))
                && s.unfunded()) {
            db.sql("UPDATE ticket_payment_attempt SET status='DECLINED' WHERE payment_id=? AND attempt_id=?")
                    .params(o.paymentId(), s.attemptId()).update();
            if (Objects.equals(s.attemptId(), o.attemptId()) && "PAYMENT_VERIFYING".equals(o.status())) {
                db.sql("UPDATE ticket_order SET status='AWAITING_PAYMENT' WHERE id=?").param(o.orderId()).update();
                db.sql("UPDATE ticket_payment SET next_verify_at=NULL WHERE payment_id=?").param(o.paymentId())
                        .update();
            }
            return Settlement.APPLIED;
        }
        return Settlement.UNRESOLVED;
    }

    /** 对照关闭事实中的尝试与平台永久保存的尝试结果。渠道整单可以保留上次拒付的尝试号。
     * @param o 平台原单
     * @param s 资金字段已核实的关闭结果
     * @param known 渠道所指尝试在平台的状态
     * @return 回执与已提交尝试及实收事实相符时为真
     */
    private boolean closeMatches(Order o, Statement s, String known) {
        if (o.transactionId() != null || "REPORTED_PAID".equals(o.attemptStatus())) {
            return false;
        }
        if (s.attemptId() == null) {
            return true;
        }
        if ("DECLINED".equals(s.attemptResult())) {
            return "DECLINED".equals(known)
                    || ("SENT_UNKNOWN".equals(known) && Objects.equals(o.attemptId(), s.attemptId()));
        }
        return Objects.equals(o.attemptId(), s.attemptId()) && ("SENT_UNKNOWN".equals(known) || "CLOSED".equals(known));
    }

    /** 已确认关闭整单时结束当前尚无确定结果的尝试，历史明确拒付仍按原号查回。
     * @param o 已关闭订单的原支付单与平台当前尝试
     */
    private void closeAttempt(Order o) {
        if (o.paymentId() != null && o.attemptId() != null) {
            db.sql("""
                    UPDATE ticket_payment_attempt SET status='CLOSED' WHERE payment_id=? AND attempt_id=?
                    AND status IN ('SENT_UNKNOWN','NOT_SENT')
                    """).params(o.paymentId(), o.attemptId()).update();
        }
    }

    /** 核对已确认的原交易及确实收款的那次尝试。原交易号相同但尝试、金额或时刻有差异时仍需核实。
     * @param o 平台原单
     * @param s 渠道付款或退款事实
     * @return 该笔实收的全部归属和金额均对应平台记录时为真
     */
    boolean confirmedReceipt(Order o, Statement s) {
        if (!s.timelyPayment() || !"PAID".equals(s.attemptResult()) || !s.matches(o.binding())
                || !Objects.equals(o.paymentId(), s.paymentId())
                || !Objects.equals(o.transactionId(), s.transactionId())) {
            return false;
        }
        boolean matches = db.sql("""
                SELECT COUNT(*) FROM ticket_payment_attempt WHERE payment_id=? AND attempt_id=? AND status='PAID'
                AND BINARY reported_transaction=BINARY ? AND reported_paid_at=? AND reported_received_cents=?
                """).params(o.paymentId(), s.attemptId(), s.transactionId(), s.paidAt(), s.receivedCents())
                .query(Integer.class).single() == 1;
        if (!matches || !"REFUNDED".equals(s.status())) {
            return matches;
        }
        return db.sql("""
                SELECT EXISTS (SELECT 1 FROM ticket_refund WHERE order_id=? AND payment_id=?
                    AND BINARY transaction_id=BINARY ? AND amount_cents=?
                    AND (refund_id IS NULL OR (BINARY refund_id=BINARY ? AND refunded_at=?)))
                """)
                .params(o.orderId(), o.paymentId(), s.transactionId(), s.refundedCents(), s.refundId(), s.refundedAt())
                .query(Boolean.class).single();

    }

    /**
     * 按原尝试核实同步回执并记录首次实收。矛盾结果保留原支付单查单义务。
     * @param id 原订单
     * @param attempted 发往渠道的尝试号
     * @param s 渠道 HTTP 回执
     * @return 原尝试已确认的付款进度或明确业务结果，无可靠结论时为空
     */
    @Transactional(isolation = org.springframework.transaction.annotation.Isolation.READ_COMMITTED)
    public Progress direct(long id, String attempted, Statement s) {
        Order o = lock(id);
        if (s != null && Objects.equals(o.paymentId(), s.paymentId()) && Objects.equals(attempted, s.attemptId())
                && s.matches(o.binding())) {
            if ("PAID".equals(s.status()) && "PAID".equals(s.attemptResult()) && s.timelyPayment()
                    && s.paidAt().compareTo(o.lockedAt()) >= 0 && Objects.equals(attempted, o.attemptId())) {
                var result = apply(o, s, "DIRECT", null);
                if (result.paid() != null) {
                    return result.paid();
                }
            } else if (!"PAID".equals(s.status()) && !"REFUNDED".equals(s.status())
                    && apply(o, s, "DIRECT", null).applied()) {
                return progress(id, attempted);
            }
        }
        if (o.possiblySent()) {
            db.sql("UPDATE ticket_payment SET next_verify_at=COALESCE(next_verify_at,UNIX_TIMESTAMP(NOW(6))+?) WHERE payment_id=?")
                    .params(verifyDelay, o.paymentId()).update();
        }
        return null;
    }

    /**
     * 在独立一致性快照中核实提交结果不明确的本次实收，只读已登记的成功尝试。
     * @param s 待核实的完整实收事实
     * @return 与该事实精确匹配且已提交的付款进度，其余结果为空
     */
    @Transactional(readOnly = true, isolation = org.springframework.transaction.annotation.Isolation.REPEATABLE_READ)
    public Progress confirmed(Statement s) {
        Order o = snapshot(s.orderId());
        if (!o.possiblySent() || s.paidAt().compareTo(o.lockedAt()) < 0
                || !Objects.equals(o.attemptId(), s.attemptId()) || !confirmedReceipt(o, s)) {
            return null;
        }
        return paid(o, s, o.status()).paid();
    }
}
