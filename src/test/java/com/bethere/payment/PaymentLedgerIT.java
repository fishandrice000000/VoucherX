package com.bethere.payment;

import static org.assertj.core.api.Assertions.*;
import java.math.BigDecimal;
import java.time.Duration;
import java.util.UUID;
import com.bethere.order.OrderInventoryReturn;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.*;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.*;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.web.server.ResponseStatusException;
import org.testcontainers.junit.jupiter.*;
import org.testcontainers.mysql.MySQLContainer;
import tools.jackson.databind.json.JsonMapper;

/** 以独立主库的单笔订单验证各资金裁决及原桶归还，在事务之间重建处理器读取原号。 */
@Testcontainers
class PaymentLedgerIT {
    /** 平台独立临时 MySQL。 */
    @Container
    private static final MySQLContainer MYSQL = new MySQLContainer("mysql:8.0");
    /** 已迁移的普通池 SQL 入口。 */
    private JdbcClient db;
    /** 原单支付业务。 */
    private PaymentLedger ledger;
    /** 读写原通知。 */
    private NoticeLedger notices;
    /** 每笔业务明确控制提交点。 */
    private TransactionTemplate tx;
    /** 原单全额退款义务登记。 */
    private RefundSettlement refunds;
    /** 已锁票测试观众。 */
    private static final long ACTOR = 123;

    /** 连入独立平台库，应用真实迁移与库存事务。 */
    @BeforeEach
    void open() {
        var source = new DriverManagerDataSource(MYSQL.getJdbcUrl(), MYSQL.getUsername(), MYSQL.getPassword());
        Flyway.configure().dataSource(source).load().migrate();
        var jdbc = new JdbcTemplate(source);
        var inventory = new OrderInventoryReturn(jdbc);
        var manager = new DataSourceTransactionManager(source);
        db = JdbcClient.create(jdbc);
        var settings = new PaymentSettings(null,
                new PaymentSettings.Http(Duration.ofMillis(300), Duration.ofSeconds(1)),
                new PaymentSettings.Reconcile(20, 20, 4, Duration.ofSeconds(5), Duration.ofSeconds(5)));
        ledger = new PaymentLedger(db, inventory, settings, Duration.ofSeconds(5));
        notices = new NoticeLedger(db, ledger, JsonMapper.builder().build(), Duration.ofSeconds(5));
        refunds = new RefundSettlement(inventory, ledger, db, null, null, manager, 32, Duration.ofSeconds(10),
                Duration.ofSeconds(1));
        tx = new TransactionTemplate(manager);
        tx.setIsolationLevel(TransactionDefinition.ISOLATION_READ_COMMITTED);
    }

    /** 准备一个已扣实际桶、尚未发起付款的待支付订单。
     * @param id 本用例的独立场次和订单编号
     */
    private void fixture(long id) {
        db.sql("INSERT INTO organizer VALUES(1,'主办方') ON DUPLICATE KEY UPDATE id=1").update();
        db.sql("INSERT INTO audience_account VALUES(?,'观众') ON DUPLICATE KEY UPDATE id=id").param(ACTOR).update();
        db.sql("""
                INSERT INTO ticket_session(id,organizer_id,publish_request_no,name,price_cents,total_quantity,bucket_count,
                       sale_start,sale_end,admission_start,admission_end,reservation_version,entry_state)
                VALUES(?,1,?,'测试',18000,1,1,1,3000000000,1,3100000000,1,'OPEN')
                """)
                .params(id, "publish-" + id).update();
        db.sql("INSERT INTO inventory_bucket VALUES(?,0,0)").param(id).update();
        var r = UUID.randomUUID().toString();
        db.sql("""
                INSERT INTO purchase_request(request_id,session_id,account_id,reservation_version,arrived_at,accepted_at,status,completed_at)
                VALUES(UUID_TO_BIN(?),?,?,1,1,1,'SUCCEEDED',2)
                """)
                .params(r, id, ACTOR).update();
        db.sql("""
                INSERT INTO ticket_order(id,purchase_request_id,account_id,session_id,source_bucket_no,price_cents,locked_at,payment_window_seconds,payment_deadline,status)
                VALUES(?,UUID_TO_BIN(?),?,?,0,18000,1,2999999999,3000000000,'AWAITING_PAYMENT')
                """)
                .params(id, r, ACTOR, id).update();
    }

    /** 实收通知消费事务可回滚，重建后同通知、同交易推进一次，迟到失败保留原结果。 */
    @Test
    void commitsPaidAndHandledNoticeTogether() {
        long id = 101;
        fixture(id);
        assertThat(ledger.snapshot(id).paymentId()).isNull();
        assertThatThrownBy(() -> tx.execute(t -> ledger.prepare(id, ACTOR + 1, "a")))
                .isInstanceOf(ResponseStatusException.class);
        var start = tx.execute(t -> ledger.prepare(id, ACTOR, "a"));
        assertThat(start.attemptStatus()).isEqualTo("NOT_SENT");
        tx.execute(t -> ledger.markSending(id, "a"));
        assertThat(tx.execute(t -> ledger.prepare(id, ACTOR, "other")).attemptId()).isEqualTo("a");
        var paid = receipt(id, start.paymentId(), "a", "PAID");
        var contradictory = new ChannelProtocol.Statement(paid.paymentId(), id, 18000, paid.deadline(), "PAID", "a",
                "PAID",
                paid.transactionId(), paid.paidAt(), null, null, 18000L, 18000L);
        tx.executeWithoutResult(t -> ledger.direct(id, "a", contradictory));
        assertThat(ledger.progress(id, "a").attemptStatus()).isEqualTo("SENT_UNKNOWN");
        var malformed = new ChannelProtocol.Notice(UUID.randomUUID().toString(), contradictory);
        tx.execute(t -> notices.receive(malformed));
        tx.execute(t -> notices.consume(malformed.noticeId()));
        assertThat(noticeStatus(malformed.noticeId())).isEqualTo("VERIFY");
        assertThat(ledger.snapshot(id).transactionId()).isNull();
        tx.executeWithoutResult(t -> ledger.direct(id, "a", paid));
        var replay = tx.execute(t -> ledger.prepare(id, ACTOR, "a"));
        assertThat(replay.attemptStatus()).isEqualTo("REPORTED_PAID");
        assertThat(replay.transactionId()).isEqualTo(paid.transactionId());
        assertThat(replay.orderStatus()).isEqualTo("PAYMENT_VERIFYING");
        var n = new ChannelProtocol.Notice(UUID.randomUUID().toString(), paid);
        tx.execute(t -> notices.receive(n));
        open();
        tx.execute(t -> {
            notices.consume(n.noticeId());
            t.setRollbackOnly();
            return null;
        });
        assertThat(ledger.snapshot(id).status()).isEqualTo("PAYMENT_VERIFYING");
        assertThat(noticeStatus(n.noticeId())).isEqualTo("PENDING");
        assertThat((Long) tx.execute(t -> notices.consume(n.noticeId()))).isEqualTo(id);
        assertThat(noticeStatus(n.noticeId())).isEqualTo("DONE");
        tx.execute(t -> notices.receive(n));
        tx.execute(t -> notices.consume(n.noticeId()));
        assertThat(ledger.snapshot(id).status()).isEqualTo("PAID_PENDING_ISSUE");
        assertThat(ledger.snapshot(id).transactionId()).isEqualTo(paid.transactionId());
        assertThat(tx.execute(t -> ledger.prepare(id, ACTOR, "a")).attemptStatus()).isEqualTo("PAID");
        assertThat(balance(id)).isZero();
        // 旧订单在入场截止停止出票后只能登记一次原桶归还及退款义务。
        tx.executeWithoutResult(t -> refunds.register(id));
        tx.executeWithoutResult(t -> refunds.register(id));
        assertThat(ledger.snapshot(id).status()).isEqualTo("REFUND_PENDING");
        assertThat(balance(id)).isEqualTo(1);
        assertThat(
                db.sql("SELECT amount_cents FROM ticket_refund WHERE order_id=?").param(id).query(Long.class).single())
                .isEqualTo(18000);
    }

    /** 从未实际发送的付款本地可关；可能已送达而未获渠道结果的付款须保留原桶。 */
    @Test
    void distinguishesNeverSentFromUnknownAndClosesOnce() {
        long local = 102;
        fixture(local);
        tx.execute(t -> ledger.prepare(local, ACTOR, "a"));
        tx.execute(t -> ledger.cancel(local, ACTOR));
        assertThat((PaymentLedger.Order) tx.execute(t -> ledger.markSending(local, "a"))).isNull();
        assertThat(balance(local)).isEqualTo(1);
        assertThat(tx.execute(t -> ledger.prepare(local, ACTOR, "a")).attemptStatus()).isEqualTo("CLOSED");
        long uncertain = 103;
        fixture(uncertain);
        var prepared = tx.execute(t -> ledger.prepare(uncertain, ACTOR, "b"));
        tx.execute(t -> ledger.markSending(uncertain, "b"));
        assertThat((String) tx.execute(t -> ledger.cancel(uncertain, ACTOR))).isEqualTo("CLOSE_VERIFYING");
        assertThat(balance(uncertain)).isZero();
        var contradictory = new ChannelProtocol.Statement(prepared.paymentId(), uncertain, 18000,
                new BigDecimal("3000000000"),
                "CLOSED", "b", "PAID", null, null, null, null, 18000L, null);
        var notice = new ChannelProtocol.Notice(UUID.randomUUID().toString(), contradictory);
        tx.execute(t -> notices.receive(notice));
        tx.execute(t -> notices.consume(notice.noticeId()));
        assertThat(noticeStatus(notice.noticeId())).isEqualTo("VERIFY");
        assertThat(balance(uncertain)).isZero();
        assertThat(ledger.snapshot(uncertain).status()).isEqualTo("CLOSE_VERIFYING");
        var closed = new ChannelProtocol.Statement(prepared.paymentId(), uncertain, 18000, new BigDecimal("3000000000"),
                "CLOSED", null, null, null, null, null, null, null, null);
        tx.execute(t -> ledger.apply(ledger.lock(uncertain), closed, true));
        tx.execute(t -> ledger.apply(ledger.lock(uncertain), closed, true));
        assertThat(ledger.snapshot(uncertain).status()).isEqualTo("CLOSED");
        assertThat(tx.execute(t -> ledger.prepare(uncertain, ACTOR, "b")).attemptStatus()).isEqualTo("CLOSED");
        var late = new ChannelProtocol.Notice(UUID.randomUUID().toString(),
                receipt(uncertain, prepared.paymentId(), "b", "PAID"));
        tx.execute(t -> notices.receive(late));
        tx.execute(t -> notices.consume(late.noticeId()));
        assertThat(noticeStatus(late.noticeId())).isEqualTo("VERIFY");
        assertThat(ledger.snapshot(uncertain).transactionId()).isNull();
        assertThat(balance(uncertain)).isEqualTo(1);
    }

    /** 旧拒付已确定、新尝试尚未发出时确认渠道整单关闭，只结束新尝试。 */
    @Test
    void channelClosePreservesDeclinedEarlierAttempt() {
        long id = 105;
        fixture(id);
        var p = tx.execute(t -> ledger.prepare(id, ACTOR, "declined")).paymentId();
        tx.execute(t -> ledger.markSending(id, "declined"));
        tx.executeWithoutResult(t -> ledger.direct(id, "declined", receipt(id, p, "declined", "OPEN")));
        tx.execute(t -> ledger.prepare(id, ACTOR, "next"));
        tx.execute(t -> ledger.cancel(id, ACTOR));
        var closed = new ChannelProtocol.Statement(p, id, 18000, new BigDecimal("3000000000"), "CLOSED",
                "declined", "DECLINED", null, null, null, null, null, null);
        tx.execute(t -> ledger.apply(ledger.lock(id), closed, true));
        assertThat(tx.execute(t -> ledger.prepare(id, ACTOR, "declined")).attemptStatus()).isEqualTo("DECLINED");
        assertThat(tx.execute(t -> ledger.prepare(id, ACTOR, "next")).attemptStatus()).isEqualTo("CLOSED");
        assertThat(balance(id)).isEqualTo(1);
    }

    /** 旧尝试明确拒付后才允许下一个尝试。冲突金额触发原 P 核实。 */
    @Test
    void refusesConflictingAmountAndKeepsPriorDecline() {
        long id = 104;
        fixture(id);
        var first = tx.execute(t -> ledger.prepare(id, ACTOR, "a1"));
        tx.execute(t -> ledger.markSending(id, "a1"));
        var decline = receipt(id, first.paymentId(), "a1", "OPEN");
        tx.executeWithoutResult(t -> ledger.direct(id, "a1", decline));
        var second = tx.execute(t -> ledger.prepare(id, ACTOR, "a2"));
        assertThat(second.paymentId()).isEqualTo(first.paymentId());
        tx.execute(t -> ledger.markSending(id, "a2"));
        var changed = new ChannelProtocol.Notice(UUID.randomUUID().toString(),
                receipt(id, second.paymentId(), "a1", "CLOSED"));
        tx.execute(t -> notices.receive(changed));
        tx.execute(t -> notices.consume(changed.noticeId()));
        assertThat(noticeStatus(changed.noticeId())).isEqualTo("VERIFY");
        assertThat(balance(id)).isZero();
        assertThat(ledger.snapshot(id).status()).isEqualTo("PAYMENT_VERIFYING");
        var s = receipt(id, second.paymentId(), "a2", "PAID");
        // 返回的是 A2 的字段，实际完成的 HTTP 却是迟到的 A1。
        tx.executeWithoutResult(t -> ledger.direct(id, "a1", s));
        assertThat(ledger.progress(id, "a2").attemptStatus()).isEqualTo("SENT_UNKNOWN");
        var malformed = new ChannelProtocol.Statement(s.paymentId(), id, 17000, s.deadline(), s.status(), s.attemptId(),
                s.attemptResult(), s.transactionId(), s.paidAt(), null, null, 18000L, null);
        var n = new ChannelProtocol.Notice(UUID.randomUUID().toString(), malformed);
        tx.execute(t -> notices.receive(n));
        tx.execute(t -> notices.consume(n.noticeId()));
        assertThat(noticeStatus(n.noticeId())).isEqualTo("VERIFY");
        assertThat(ledger.snapshot(id).transactionId()).isNull();
        tx.execute(t -> ledger.apply(ledger.lock(id), s, true));
        var wrongAttempt = new ChannelProtocol.Statement(s.paymentId(), id, s.amountCents(), s.deadline(), "PAID", "a1",
                "PAID",
                s.transactionId(), s.paidAt(), null, null, s.receivedCents(), null);
        var wrongNotice = new ChannelProtocol.Notice(UUID.randomUUID().toString(), wrongAttempt);
        tx.execute(t -> notices.receive(wrongNotice));
        tx.execute(t -> notices.consume(wrongNotice.noticeId()));
        assertThat(noticeStatus(wrongNotice.noticeId())).isEqualTo("VERIFY");
        tx.executeWithoutResult(t -> ledger.direct(id, "a1", decline));
        assertThat(tx.execute(t -> ledger.prepare(id, ACTOR, "a1")).attemptStatus()).isEqualTo("DECLINED");
        assertThat(ledger.snapshot(id).status()).isEqualTo("PAID_PENDING_ISSUE");
    }

    /** 查本场原桶实际余额。
     * @param id 场次号
     * @return 余额
     */
    private long balance(long id) {
        return db.sql("SELECT remaining_quantity FROM inventory_bucket WHERE session_id=? AND bucket_no=0").param(id)
                .query(Long.class).single();
    }

    /** 查原通知处理状态。
     * @param id 通知号
     * @return 当前已提交状态
     */
    private String noticeStatus(String id) {
        return db.sql("SELECT status FROM ticket_payment_notice WHERE notice_id=?").param(id).query(String.class)
                .single();
    }

    /** 构造与原订单相符的渠道回执。
     * @param id 原订单
     * @param p 原支付单
     * @param a 原尝试
     * @param status 测试指定的分支
     * @return 固定时间、固定金额的资金结果
     */
    private ChannelProtocol.Statement receipt(long id, String p, String a, String status) {
        boolean paid = "PAID".equals(status);
        return new ChannelProtocol.Statement(p, id, 18000, new BigDecimal("3000000000"), status, a,
                paid ? "PAID" : "OPEN".equals(status) ? "DECLINED" : "CLOSED",
                paid ? UUID.randomUUID().toString() : null, paid ? new BigDecimal("2999999999.999999") : null, null,
                null, paid ? 18000L : null, null);
    }
}
