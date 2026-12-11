package com.bethere.payment;

import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;
import java.io.IOException;
import java.math.BigDecimal;
import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;
import com.bethere.messaging.BusinessMessages;
import com.bethere.ticket.TicketIssuance;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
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
    private static final MySQLContainer MYSQL = new MySQLContainer("mysql:8.0")
            .withCommand("--log-bin-trust-function-creators=1");
    /** 已迁移的普通池 SQL 入口。 */
    private JdbcClient db;
    /** 与恢复器及出票器共享的普通池入口。 */
    private JdbcTemplate jdbc;
    /** 支付事件记录与状态写回。 */
    private PaymentOutbox outbox;
    /** 本组用例共用的支付参数。 */
    private PaymentSettings settings;
    /** 记录按原支付号访问的渠道替身。 */
    private ChannelClient channel;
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
        jdbc = new JdbcTemplate(source);
        var inventory = new OrderInventoryReturn(jdbc);
        var manager = new DataSourceTransactionManager(source);
        db = JdbcClient.create(jdbc);
        settings = new PaymentSettings(null,
                new PaymentSettings.Http(Duration.ofMillis(300), Duration.ofSeconds(1)),
                new PaymentSettings.Reconcile(20, 20, 4, Duration.ofSeconds(5), Duration.ofSeconds(5)), true, 512);
        outbox = new PaymentOutbox(db, event -> {
        }, boxSettings());
        ledger = new PaymentLedger(db, inventory, settings, outbox, Duration.ofSeconds(30), Duration.ofSeconds(10));
        notices = new NoticeLedger(db, ledger, JsonMapper.builder().build());
        channel = mock(ChannelClient.class);
        when(channel.configured()).thenReturn(true);
        var budget = new ReconcileBudget(settings.reconcile(), System::nanoTime);
        refunds = new RefundSettlement(inventory, ledger, db, channel, new PaymentLookupGate(db, budget, settings),
                manager, com.bethere.admission.BreakerConfiguration.Bypass.INSTANCE, 1, Duration.ofMinutes(5),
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
                INSERT INTO ticket_order(reservation_version,arrived_at,lock_decided_at,id,purchase_request_id,account_id,session_id,source_bucket_no,price_cents,locked_at,payment_window_seconds,payment_deadline,status)
                VALUES(1,1,2,?,UUID_TO_BIN(?),?,?,0,18000,1,2999999999,3000000000,'AWAITING_PAYMENT')
                """)
                .params(id, r, ACTOR, id).update();
    }

    /** 开路查回只读原尝试，拒绝非本人订单，不增加支付单、尝试或发送事实。 */
    @Test
    void inspectsOriginalAttemptWithoutWritingLedger() {
        long id = 401;
        fixture(id);
        var first = tx.execute(t -> ledger.inspectWithoutSending(id, ACTOR, "a"));
        assertThat(first.attemptStatus()).isEqualTo("NOT_SENT");
        assertThat(first.paymentId()).isNull();
        assertThat(db.sql("SELECT COUNT(*) FROM ticket_payment WHERE order_id=?").param(id)
                .query(Integer.class).single()).isZero();
        assertThatThrownBy(() -> tx.execute(t -> ledger.inspectWithoutSending(id, ACTOR + 1, "a")))
                .isInstanceOf(ResponseStatusException.class).hasMessageContaining("404");

        var sending = tx.execute(t -> ledger.prepareAndMark(id, ACTOR, "a"));
        var unknown = tx.execute(t -> ledger.inspectWithoutSending(id, ACTOR, "other"));
        assertThat(unknown.attemptStatus()).isEqualTo("SENT_UNKNOWN");
        assertThat(unknown.attemptId()).isEqualTo("a");
        assertThat(unknown.paymentId()).isEqualTo(sending.progress().paymentId());
        assertThat(db.sql("SELECT COUNT(*) FROM ticket_payment_attempt WHERE payment_id=?")
                .param(unknown.paymentId()).query(Integer.class).single()).isOne();
        assertThat(balance(id)).isZero();
    }

    /**
     * 在真实主库保存待查、待关及待退款义务。共用熔断开路时出站为零，回调仍能登记实收。
     * @throws Exception 等待后台领取和原通知处理失败
     */
    @Test
    void sharedChannelBreakerDefersRecoveryAndStillAcceptsNotices() throws Exception {
        long verifying = 402;
        long closing = 403;
        long refunding = 404;
        fixture(verifying);
        fixture(closing);
        fixture(refunding);
        String pay = tx.execute(t -> ledger.prepareAndMark(verifying, ACTOR, "a")).progress().paymentId();
        tx.execute(t -> ledger.prepareAndMark(closing, ACTOR, "a"));
        tx.execute(t -> ledger.cancel(closing, ACTOR));
        String refund = tx.execute(t -> ledger.prepareAndMark(refunding, ACTOR, "a")).progress().paymentId();
        tx.execute(t -> ledger.direct(refunding, "a", receipt(refunding, refund, "a", "PAID")));
        tx.executeWithoutResult(t -> refunds.register(refunding));
        db.sql("UPDATE ticket_refund SET next_retry_at=0 WHERE order_id=?").param(refunding).update();
        db.sql("UPDATE ticket_payment SET next_verify_at=-9 WHERE order_id IN (?,?)")
                .params(verifying, closing).update();

        var breaker = new com.bethere.admission.DependencyCircuitBreaker(Duration.ofSeconds(10),
                Duration.ofSeconds(30), 1, 100, 1);
        breaker.tryAcquire().orElseThrow().complete(false);
        var confirmation = new PaymentConfirmation(ledger, notices, settings,
                new PaymentExecutionSettings(true, 1, 0, Duration.ofMillis(250), Duration.ofSeconds(5),
                        Duration.ofSeconds(2)),
                new SimpleMeterRegistry(), 2, 4);
        var gate = new PaymentLookupGate(db, new ReconcileBudget(settings.reconcile(), System::nanoTime), settings);
        var recovery = new PaymentRecovery(db, ledger, confirmation, channel, gate, tx.getTransactionManager(),
                settings, breaker, 32, Duration.ofSeconds(1));
        var isolatedRefunds = new RefundSettlement(new OrderInventoryReturn(jdbc), ledger, db, channel, gate,
                tx.getTransactionManager(), breaker, 32, Duration.ofSeconds(10), Duration.ofSeconds(1));
        try {
            recovery.reconcile();
            isolatedRefunds.scan();
            verify(channel, timeout(3000).atLeastOnce()).deferred("lookup");
            verify(channel, timeout(3000).atLeastOnce()).deferred("close");
            verify(channel, atLeastOnce()).deferred("refund");
            verify(channel, never()).call(anyString(), any(), any(String[].class));
            assertThat(db.sql("SELECT attempts FROM ticket_refund WHERE order_id=?").param(refunding)
                    .query(Integer.class).single()).isZero();
            assertThat(ledger.snapshot(closing).status()).isEqualTo("CLOSE_VERIFYING");
            assertThat(balance(closing)).isZero();
            assertThat(confirmation.receive(new ChannelProtocol.Notice(UUID.randomUUID().toString(),
                    receipt(verifying, pay, "a", "PAID"))).get(5, java.util.concurrent.TimeUnit.SECONDS))
                    .isEqualTo(NoticeLedger.Result.CONFIRMED);
            assertThat(ledger.snapshot(verifying).status()).isEqualTo("PAID_PENDING_ISSUE");
            assertThat(eventCount(verifying)).isOne();
        } finally {
            recovery.shutdown();
            confirmation.stop();
        }
    }

    /**
     * 第二个平台实例连接同一数据库，持有独立事务服务。
     * @return 供并发原单裁决使用的账本
     */
    private PaymentLedger directLedger() {
        return new PaymentLedger(db, new OrderInventoryReturn(jdbc), settings, outbox,
                Duration.ofSeconds(30), Duration.ofSeconds(10));
    }

    /**
     * 正常事件长时间仍保留待发送，不干扰显式推进到期时刻的组件测试。
     * @return 测试发件箱预算
     */
    private PaymentOutboxSettings boxSettings() {
        return new PaymentOutboxSettings(2, 8, 64, 8, Duration.ofMillis(20), Duration.ofHours(1),
                Duration.ofMillis(100), 8, Duration.ofSeconds(10));
    }

    /** 合并登记回滚不遗留付款意图。确认回滚不影响查单，成功后不重复首投，匹配通知无需入库。 */
    @Test
    void confirmsDirectlyAndOnlySkipsAnExactPaidNotice() {
        long id = 108;
        fixture(id);
        var direct = directLedger();
        tx.executeWithoutResult(t -> {
            assertThat(direct.prepareAndMark(id, ACTOR, "a").binding()).isNotNull();
            t.setRollbackOnly();
        });
        assertThat(direct.snapshot(id).paymentId()).isNull();
        assertThat(direct.snapshot(id).status()).isEqualTo("AWAITING_PAYMENT");
        var start = tx.execute(t -> direct.prepareAndMark(id, ACTOR, "a"));
        assertThat(start.progress().attemptStatus()).isEqualTo("SENT_UNKNOWN");
        assertThat(direct.snapshot(id).nextVerifyAt()).isNotNull();
        assertThat(tx.execute(t -> direct.prepareAndMark(id, ACTOR, "other")).binding()).isNull();
        var paid = receipt(id, start.progress().paymentId(), "a", "PAID");
        tx.executeWithoutResult(t -> {
            assertThat(direct.direct(id, "a", paid)).isEqualTo(
                    new PaymentLedger.Progress(id, paid.paymentId(), "a", "PAID", "PAID_PENDING_ISSUE",
                            paid.transactionId()));
            t.setRollbackOnly();
        });
        assertThat(direct.snapshot(id).transactionId()).isNull();
        assertThat(direct.confirmed(paid)).isNull();
        assertThat(direct.snapshot(id).nextVerifyAt()).isNotNull();
        assertThat(tx.<PaymentLedger.Progress>execute(t -> direct.direct(id, "different", paid))).isNull();
        assertThat(tx.<PaymentLedger.Progress>execute(t -> direct.direct(id, "a", paid))).isNotNull();
        assertThat(tx.<PaymentLedger.Progress>execute(t -> direct.direct(id, "a", paid))).isNotNull();
        assertThat(tx.execute(t -> direct.prepareAndMark(id, ACTOR, "a")).binding()).isNull();
        assertThat(direct.snapshot(id).status()).isEqualTo("PAID_PENDING_ISSUE");
        assertThat(direct.confirmed(paid)).isEqualTo(
                new PaymentLedger.Progress(id, paid.paymentId(), "a", "PAID", "PAID_PENDING_ISSUE",
                        paid.transactionId()));
        assertThat(direct.snapshot(id).nextVerifyAt()).isNull();
        assertThat(db.sql(
                "SELECT confirmation_source FROM ticket_payment WHERE order_id=? AND confirmation_notice_id IS NULL")
                .param(id).query(String.class).single()).isEqualTo("DIRECT");

        var n = new ChannelProtocol.Notice(UUID.randomUUID().toString(), paid);
        try {
            var confirmation = new PaymentConfirmation(direct, notices, settings, new PaymentExecutionSettings(true, 1,
                    0, Duration.ofMillis(250), Duration.ofSeconds(5), Duration.ofSeconds(2)), new SimpleMeterRegistry(),
                    2, 4);
            try {
                var endpoint = new PaymentNotifications(confirmation, new SimpleMeterRegistry());
                assertThat(endpoint.receive(n).join().getStatusCode().value()).isEqualTo(204);
                assertThat(endpoint.receive(n).join().getStatusCode().value()).isEqualTo(204);
                assertThat(db.sql("SELECT COUNT(*) FROM ticket_payment_notice WHERE notice_id=?").param(n.noticeId())
                        .query(Integer.class).single()).isZero();
            } finally {
                confirmation.stop();
            }
        } finally {
            assertThat(eventCount(id)).isOne();
        }

        var other = new ChannelProtocol.Notice(n.noticeId(), receipt(id, paid.paymentId(), "a", "PAID"));
        assertThat(tx.execute(t -> notices.receive(other, false)).result())
                .isEqualTo(NoticeLedger.Result.DURABLE);
        // 已存同号原文不能被匹配的后来回调绕过。
        assertThat(notices.matchesConfirmed(n)).isNull();
        tx.execute(t -> notices.receive(n, false));
        assertThat(noticeStatus(n.noticeId())).isEqualTo("VERIFY");
        assertThat(direct.snapshot(id).transactionId()).isEqualTo(paid.transactionId());
        assertThat(direct.snapshot(id).nextVerifyAt()).isNotNull();
    }

    /** 同步结果与先到通知并发提交时恰有一个确认者获得出票交接，后到关单不能返还库存。
     * @throws Exception 并发裁决失败或超过测试等待时限
     */
    @Test
    void racesDirectWithNoticeAndCancellation() throws Exception {
        long id = 109;
        fixture(id);
        var direct = directLedger();
        var start = tx.execute(t -> direct.prepareAndMark(id, ACTOR, "a"));
        var paid = receipt(id, start.progress().paymentId(), "a", "PAID");
        var n = new ChannelProtocol.Notice(UUID.randomUUID().toString(), paid);
        var gate = new java.util.concurrent.CyclicBarrier(3);
        try (var executor = java.util.concurrent.Executors.newVirtualThreadPerTaskExecutor()) {
            var answer = executor.submit(() -> {
                gate.await(5, java.util.concurrent.TimeUnit.SECONDS);
                return tx.execute(t -> direct.direct(id, "a", paid));
            });
            var callback = executor.submit(() -> {
                gate.await(5, java.util.concurrent.TimeUnit.SECONDS);
                return tx.execute(t -> notices.receive(n, false));
            });
            gate.await(5, java.util.concurrent.TimeUnit.SECONDS);
            tx.execute(t -> direct.cancel(id, ACTOR));
            assertThat(answer.get(10, java.util.concurrent.TimeUnit.SECONDS).attemptStatus()).isEqualTo("PAID");
            assertThat(callback.get(10, java.util.concurrent.TimeUnit.SECONDS).result())
                    .isEqualTo(NoticeLedger.Result.CONFIRMED);
            assertThat(db.sql("SELECT confirmation_source FROM ticket_payment WHERE order_id=?")
                    .param(id).query(String.class).single()).isIn("DIRECT", "NOTICE");
            assertThat(eventCount(id)).isOne();
        }
        assertThat(noticeStatus(n.noticeId())).isEqualTo("DONE");
        assertThat(direct.snapshot(id).status()).isEqualTo("PAID_PENDING_ISSUE");
        assertThat(balance(id)).isZero();
    }

    /**
     * 同时释放真实付款确认、重复渠道通知和取消，由实际业务事务裁决一百笔原单。
     * @throws Exception 竞争同步、账本核实或原件写入失败
     */
    @Test
    void finalPaymentRace() throws Exception {
        Assumptions.assumeTrue(System.getProperty("final.evidence") != null);
        var issuance = new TicketIssuance(jdbc, tx.getTransactionManager(), refunds, new SimpleMeterRegistry(),
                JsonMapper.builder().build());
        try (var workers = java.util.concurrent.Executors.newVirtualThreadPerTaskExecutor()) {
            for (long order = 5_001; order <= 5_100; order++) {
                finalPaymentRace(order, issuance, workers);
            }
        }
    }

    /**
     * 以独立的渠道事实驱动同一次业务竞争并核实资金、库存和出票。
     * @param order 真实业务订单号
     * @param issuance 使用实际主库的出票器
     * @param workers 并发事务执行器
     * @throws Exception 竞争同步、会话查询或原件写入失败
     */
    private void finalPaymentRace(long order, TicketIssuance issuance, java.util.concurrent.ExecutorService workers)
            throws Exception {
        fixture(order);
        var direct = directLedger();
        String attempt = "final-" + order;
        var start = tx.execute(t -> direct.prepareAndMark(order, ACTOR, attempt));
        var paid = receipt(order, start.progress().paymentId(), attempt, "PAID");
        var n = new ChannelProtocol.Notice(UUID.randomUUID().toString(), paid);
        var gate = new java.util.concurrent.CyclicBarrier(4);
        var answer = workers.submit(() -> {
            gate.await(5, java.util.concurrent.TimeUnit.SECONDS);
            return tx.execute(t -> direct.direct(order, attempt, paid));
        });
        var callback = workers.submit(() -> {
            gate.await(5, java.util.concurrent.TimeUnit.SECONDS);
            return tx.execute(t -> notices.receive(n, false));
        });
        var repeat = workers.submit(() -> {
            gate.await(5, java.util.concurrent.TimeUnit.SECONDS);
            return tx.execute(t -> notices.receive(n, false));
        });
        var cancel = workers.submit(() -> {
            gate.await(5, java.util.concurrent.TimeUnit.SECONDS);
            return tx.execute(t -> direct.cancel(order, ACTOR));
        });
        var directResult = answer.get(10, java.util.concurrent.TimeUnit.SECONDS);
        var first = callback.get(10, java.util.concurrent.TimeUnit.SECONDS);
        var second = repeat.get(10, java.util.concurrent.TimeUnit.SECONDS);
        String cancelled = cancel.get(10, java.util.concurrent.TimeUnit.SECONDS);
        boolean fulfilled = issuance.recover(order);
        boolean replayed = issuance.recover(order);
        var facts = jdbc.queryForMap("""
                SELECT o.id,BIN_TO_UUID(o.purchase_request_id) requestId,p.payment_id,p.confirmation_source,
                       p.transaction_id,p.received_cents,o.returned_at,o.status FROM ticket_order o
                JOIN ticket_payment p ON p.order_id=o.id WHERE o.id=?
                """, order);
        int tickets = jdbc.queryForObject("SELECT COUNT(*) FROM electronic_ticket WHERE order_id=?", Integer.class,
                order);
        var result = new java.util.LinkedHashMap<String, Object>(facts);
        result.put("hit", true);
        result.put("attemptId", attempt);
        result.put("noticeId", n.noticeId());
        result.put("channelFact", paid);
        result.put("channelLayer", "immutable fixture statement");
        result.put("sync", directResult.attemptStatus());
        result.put("originalCallback", first.result());
        result.put("repeatCallback", second.result());
        result.put("noticeState", noticeStatus(n.noticeId()));
        result.put("cancel", cancelled);
        result.put("balance", balance(order));
        result.put("tickets", tickets);
        result.put("events", eventCount(order));
        com.bethere.eval.FinalEvidence.append(result);
        assertThat(facts.get("transaction_id")).isEqualTo(paid.transactionId());
        assertThat(((Number) facts.get("received_cents")).longValue()).isEqualTo(18_000L);
        assertThat(facts.get("returned_at")).isNull();
        assertThat(balance(order)).isZero();
        assertThat(eventCount(order)).isOne();
        assertThat(tickets).isOne();
        assertThat(fulfilled && replayed).isTrue();
        assertThat(noticeStatus(n.noticeId())).isEqualTo("DONE");
    }

    /**
     * 先到的错误通知进入核实后，真实同步回执可以出票，但仍要查原支付单把冲突结清。
     * @throws IOException 配置或验证主动查单替身失败
     */
    @Test
    void directConfirmationPreservesVerificationOfEarlierConflict() throws IOException {
        long id = 110;
        fixture(id);
        var direct = directLedger();
        var start = tx.execute(t -> direct.prepareAndMark(id, ACTOR, "a"));
        String p = start.progress().paymentId();
        var paid = receipt(id, p, "a", "PAID");
        var wrong = new ChannelProtocol.Notice(UUID.randomUUID().toString(), receipt(id, p, "foreign", "PAID"));
        tx.execute(t -> notices.receive(wrong, false));
        assertThat(noticeStatus(wrong.noticeId())).isEqualTo("VERIFY");
        assertThat(tx.<PaymentLedger.Progress>execute(t -> direct.direct(id, "a", paid))).isNotNull();
        assertThat(direct.snapshot(id).nextVerifyAt()).isNotNull();
        db.sql("UPDATE ticket_payment SET next_verify_at=-1 WHERE order_id=?").param(id).update();
        when(channel.call(p, null)).thenReturn(paid);
        var confirmation = new PaymentConfirmation(direct, notices, settings, new PaymentExecutionSettings(true, 1, 0,
                Duration.ofMillis(250), Duration.ofSeconds(5), Duration.ofSeconds(2)), new SimpleMeterRegistry(), 2, 4);
        var recovery = new PaymentRecovery(db, direct, confirmation, channel,
                new PaymentLookupGate(db, new ReconcileBudget(settings.reconcile(), System::nanoTime), settings),
                tx.getTransactionManager(), settings, com.bethere.admission.BreakerConfiguration.Bypass.INSTANCE,
                1, Duration.ofSeconds(1));
        try {
            recovery.reconcile();
            org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(5))
                    .until(() -> "DONE".equals(noticeStatus(wrong.noticeId())));
            assertThat(direct.snapshot(id).nextVerifyAt()).isNull();
            assertThat(direct.snapshot(id).transactionId()).isEqualTo(paid.transactionId());
            verify(channel).call(p, null);
            assertThat(eventCount(id)).isOne();
        } finally {
            recovery.shutdown();
            confirmation.stop();
        }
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
        tx.execute(t -> notices.receive(malformed, false));
        assertThat(noticeStatus(malformed.noticeId())).isEqualTo("VERIFY");
        assertThat(ledger.snapshot(id).transactionId()).isNull();
        var n = new ChannelProtocol.Notice(UUID.randomUUID().toString(), paid);
        jdbc.execute("CREATE TRIGGER fail_outbox BEFORE INSERT ON ticket_payment_outbox FOR EACH ROW "
                + "SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='test outbox failure'");
        try {
            assertThatThrownBy(() -> tx.execute(t -> notices.receive(n, false))).isInstanceOf(RuntimeException.class);
            assertThat(ledger.snapshot(id).status()).isEqualTo("PAYMENT_VERIFYING");
            assertThat(eventCount(id)).isZero();
            assertThat(db.sql("SELECT COUNT(*) FROM ticket_payment_notice WHERE notice_id=?").param(n.noticeId())
                    .query(Integer.class).single()).isZero();
        } finally {
            jdbc.execute("DROP TRIGGER fail_outbox");
        }
        open();
        assertThat(tx.execute(t -> notices.receive(n, false)).result())
                .isEqualTo(NoticeLedger.Result.CONFIRMED);
        assertThat(noticeStatus(n.noticeId())).isEqualTo("DONE");
        assertThat(eventCount(id)).isOne();
        tx.execute(t -> notices.receive(n, false));
        assertThat(eventCount(id)).isOne();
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
        tx.execute(t -> notices.receive(notice, false));
        assertThat(noticeStatus(notice.noticeId())).isEqualTo("VERIFY");
        assertThat(balance(uncertain)).isZero();
        assertThat(ledger.snapshot(uncertain).status()).isEqualTo("CLOSE_VERIFYING");
        var closed = new ChannelProtocol.Statement(prepared.paymentId(), uncertain, 18000, new BigDecimal("3000000000"),
                "CLOSED", null, null, null, null, null, null, null, null);
        tx.execute(t -> ledger.apply(ledger.lock(uncertain), closed, "RECONCILE", null));
        tx.execute(t -> ledger.apply(ledger.lock(uncertain), closed, "RECONCILE", null));
        assertThat(ledger.snapshot(uncertain).status()).isEqualTo("CLOSED");
        assertThat(tx.execute(t -> ledger.prepare(uncertain, ACTOR, "b")).attemptStatus()).isEqualTo("CLOSED");
        var late = new ChannelProtocol.Notice(UUID.randomUUID().toString(),
                receipt(uncertain, prepared.paymentId(), "b", "PAID"));
        tx.execute(t -> notices.receive(late, false));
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
        tx.execute(t -> ledger.apply(ledger.lock(id), closed, "RECONCILE", null));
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
        tx.execute(t -> notices.receive(changed, false));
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
        tx.execute(t -> notices.receive(n, false));
        assertThat(noticeStatus(n.noticeId())).isEqualTo("VERIFY");
        assertThat(ledger.snapshot(id).transactionId()).isNull();
        tx.execute(t -> ledger.apply(ledger.lock(id), s, "RECONCILE", null));
        var wrongAttempt = new ChannelProtocol.Statement(s.paymentId(), id, s.amountCents(), s.deadline(), "PAID", "a1",
                "PAID",
                s.transactionId(), s.paidAt(), null, null, s.receivedCents(), null);
        var wrongNotice = new ChannelProtocol.Notice(UUID.randomUUID().toString(), wrongAttempt);
        tx.execute(t -> notices.receive(wrongNotice, false));
        assertThat(noticeStatus(wrongNotice.noticeId())).isEqualTo("VERIFY");
        tx.executeWithoutResult(t -> ledger.direct(id, "a1", decline));
        assertThat(tx.execute(t -> ledger.prepare(id, ACTOR, "a1")).attemptStatus()).isEqualTo("DECLINED");
        assertThat(ledger.snapshot(id).status()).isEqualTo("PAID_PENDING_ISSUE");
    }

    /** 入场剩余时间进入提前量后立即检查，超过截止统一转入原交易全额退款。 */
    @Test
    void nearAdmissionCutoffBecomesDueBeforeTheNormalDelay() {
        long id = 111;
        fixture(id);
        var start = tx.execute(t -> ledger.prepareAndMark(id, ACTOR, "near-admission"));
        var paid = receipt(id, start.progress().paymentId(), "near-admission", "PAID");
        jdbc.update("UPDATE ticket_session SET sale_end=2,admission_end=UNIX_TIMESTAMP(NOW(6))+8 WHERE id=?", id);
        assertThat(tx.<PaymentLedger.Progress>execute(t -> ledger.direct(id, "near-admission", paid))).isNotNull();
        assertThat(db.sql("SELECT next_retry_at<=UNIX_TIMESTAMP(NOW(6)) FROM ticket_order WHERE id=?")
                .param(id).query(Boolean.class).single()).isTrue();
        jdbc.update("UPDATE ticket_session SET admission_end=3 WHERE id=?", id);
        var issuance = new TicketIssuance(jdbc, tx.getTransactionManager(), refunds, new SimpleMeterRegistry(),
                JsonMapper.builder().build());
        assertThat(issuance.recover(id)).isTrue();
        assertThat(issuance.recover(id)).isTrue();
        assertThat(eventCount(id)).isOne();
        assertThat(balance(id)).isOne();
        assertThat(db.sql("SELECT amount_cents FROM ticket_refund WHERE order_id=?").param(id)
                .query(Long.class).single()).isEqualTo(18000L);
    }

    /** 已提交但未首投的事件重启后恢复。Broker 确认的批量写回失败后仍重发同一事实。 */
    @Test
    void retriesTheSamePaymentEventAfterUnwrittenBrokerAck() {
        long id = 106;
        fixture(id);
        var start = tx.execute(t -> ledger.prepareAndMark(id, ACTOR, "lost-event"));
        var paid = receipt(id, start.progress().paymentId(), "lost-event", "PAID");
        tx.execute(t -> ledger.direct(id, "lost-event", paid));
        String eventId = PaymentConfirmed.id(paid.paymentId());
        String due = "UPDATE ticket_payment_outbox SET next_publish_at=0 WHERE event_id=?";
        db.sql(due).param(eventId).update();
        var box = spy(outbox);
        doThrow(new org.springframework.dao.TransientDataAccessResourceException("test write failure"))
                .doCallRealMethod().when(box).markPublished(anyList());
        var messages = mock(BusinessMessages.class);
        var captured = new java.util.concurrent.CopyOnWriteArrayList<PaymentConfirmed>();
        var blocked = new java.util.concurrent.atomic.AtomicBoolean(true);
        when(messages.sendPaymentConfirmed(any(), eq(false))).thenAnswer(call -> {
            if (blocked.getAndSet(false)) {
                return com.bethere.order.lock.OrderLockProducer.SendResult.BREAKER_REJECTED;
            }
            captured.add(call.getArgument(0));
            return com.bethere.order.lock.OrderLockProducer.SendResult.CONFIRMED;
        });
        var mq = new com.bethere.order.lock.LockDeliveryProperties("", "topic", "producer", "consumer",
                Duration.ofSeconds(1), 2, 2, Duration.ofSeconds(1));
        var meters = new SimpleMeterRegistry();
        var publisher = new PaymentOutboxPublisher(box, messages, boxSettings(), mq, meters);
        publisher.start();
        try {
            publisher.scan();
            org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(5)).untilAsserted(
                    () -> assertThat(meters.get("bethere.payment.outbox.send").tag("outcome", "breaker_rejected")
                            .counter().count()).isOne());
            assertThat(published(eventId)).isFalse();
            assertThat(db.sql("SELECT publish_failures FROM ticket_payment_outbox WHERE event_id=?").param(eventId)
                    .query(Integer.class).single()).isZero();
            db.sql(due).param(eventId).update();
            org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> {
                publisher.scan();
                verify(box).markPublished(java.util.List.of(eventId));
            });
            assertThat(outbox.claim(eventId)).isFalse();
            assertThat(published(eventId)).isFalse();
            db.sql(due).param(eventId).update();
            org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(5)).until(() -> {
                publisher.scan();
                return published(eventId);
            });
            assertThat(captured).hasSize(2);
            assertThat(captured.getFirst()).isEqualTo(captured.getLast());
            assertThat(eventCount(id)).isOne();
        } finally {
            publisher.stop();
        }
    }

    /**
     * 核对该订单只登记一份事件。
     * @param id 原订单号
     * @return 已提交事件数
     */
    private int eventCount(long id) {
        return db.sql("SELECT COUNT(*) FROM ticket_payment_outbox WHERE order_id=?").param(id).query(Integer.class)
                .single();
    }

    /**
     * 查看当前事件是否已有发布记录。
     * @param eventId 稳定事件标识
     * @return Broker 确认是否已记录
     */
    private boolean published(String eventId) {
        return db.sql("SELECT published_at IS NOT NULL FROM ticket_payment_outbox WHERE event_id=?")
                .param(eventId).query(Boolean.class).single();
    }

    /** 首次退款已在渠道提交但回复丢失，下一轮只查原 P 并结清原退款，迟到出票重放也不再归桶。
     * @throws IOException 配置或核对渠道替身调用时发生通信异常
     */
    @Test
    void recoversCommittedRefundByOriginalPaymentAfterResponseLoss() throws IOException {
        long id = 107;
        fixture(id);
        String p = tx.execute(t -> ledger.prepare(id, ACTOR, "lost-refund")).paymentId();
        tx.execute(t -> ledger.markSending(id, "lost-refund"));
        var paid = receipt(id, p, "lost-refund", "PAID");
        assertThat(tx.execute(t -> ledger.apply(ledger.lock(id), paid, "RECONCILE", null)).paid()).isNotNull();
        tx.executeWithoutResult(t -> refunds.register(id));
        assertThat(balance(id)).isEqualTo(1);
        var refundRequest = new ChannelProtocol.Refund(paid.transactionId(), 18000);
        var refunded = new ChannelProtocol.Statement(p, id, 18000, paid.deadline(), "REFUNDED", paid.attemptId(),
                "PAID", paid.transactionId(), paid.paidAt(), UUID.randomUUID().toString(),
                paid.paidAt().add(BigDecimal.ONE),
                18000L, 18000L);
        var channelLedger = new AtomicReference<ChannelProtocol.Statement>();
        when(channel.call(p, refundRequest, "refund")).thenAnswer(call -> {
            assertThat(channelLedger.compareAndSet(null, refunded)).isTrue();
            throw new IOException("渠道全额退款已提交，模拟 HTTP 回复丢失");
        });
        when(channel.call(p, null)).thenAnswer(call -> channelLedger.get());

        // 将本单下次到期设为零，由扫描器优先领取该单。
        String due = "UPDATE ticket_refund SET next_retry_at=0 WHERE order_id=?";
        db.sql(due).param(id).update();
        refunds.scan();
        assertThat(channelLedger.get().refundId()).isEqualTo(refunded.refundId());
        assertThat(ledger.snapshot(id).status()).isEqualTo("REFUND_PENDING");
        assertThat(db.sql("""
                SELECT COUNT(*) FROM ticket_refund WHERE order_id=? AND refund_id IS NULL
                AND attempts=1 AND next_retry_at>UNIX_TIMESTAMP(NOW(6))
                """)
                .param(id).query(Long.class).single()).isEqualTo(1);
        verify(channel, never()).call(p, null);
        var issuance = new TicketIssuance(jdbc, tx.getTransactionManager(), refunds, new SimpleMeterRegistry(),
                JsonMapper.builder().build());
        assertThat(issuance.recover(id)).isTrue();
        assertThat(balance(id)).isEqualTo(1);

        // 模拟另一实例的普通核实占用同一个 P。退款已到期，业务待办、实际次数均须保留。
        db.sql(due).param(id).update();
        db.sql("UPDATE ticket_payment SET next_verify_at=0 WHERE order_id=?").param(id).update();
        var other = new PaymentLookupGate(db, new ReconcileBudget(settings.reconcile(), System::nanoTime), settings);
        var ordinary = other.acquire(id, false);
        assertThat(ordinary).isNotNull();
        refunds.scan();
        verify(channel, never()).call(p, null);
        other.release(ordinary, true);
        refunds.scan();
        verify(channel, never()).call(p, null);
        assertThat(db.sql("SELECT COUNT(*) FROM ticket_refund WHERE order_id=? AND attempts=1 AND next_retry_at=0")
                .param(id).query(Integer.class).single()).isEqualTo(1);
        // 仅在测试库推进原 P 的再次许可时刻，退款首个实际 GET 现在可执行。
        db.sql("UPDATE ticket_payment SET verify_lease_until=0 WHERE order_id=?").param(id).update();
        refunds.scan();
        assertThat(ledger.snapshot(id).status()).isEqualTo("REFUNDED");
        db.sql("UPDATE ticket_payment SET next_verify_at=0 WHERE order_id=?").param(id).update();
        assertThat(other.acquire(id, false)).isNull();
        assertThat(db.sql("""
                SELECT COUNT(*) FROM ticket_refund WHERE order_id=? AND payment_id=? AND transaction_id=?
                AND amount_cents=18000 AND refund_id=? AND refunded_at=? AND attempts=2 AND next_retry_at IS NULL
                """)
                .params(id, p, paid.transactionId(), refunded.refundId(), refunded.refundedAt()).query(Long.class)
                .single()).isEqualTo(1);
        verify(channel).call(p, refundRequest, "refund");
        verify(channel).call(p, null);
        tx.executeWithoutResult(t -> refunds.register(id));
        assertThat(issuance.recover(id)).isTrue();
        assertThat(balance(id)).isEqualTo(1);
        assertThat(
                db.sql("SELECT COUNT(*) FROM electronic_ticket WHERE order_id=?").param(id).query(Long.class).single())
                .isZero();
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
