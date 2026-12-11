package com.bethere.order.lock;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import javax.sql.DataSource;
import com.bethere.messaging.ConsumerDataSource;
import com.bethere.messaging.ConsumerSettings;
import com.bethere.payment.ChannelProtocol;
import com.bethere.payment.PaymentLedger;
import com.bethere.payment.PaymentHttp;
import com.bethere.payment.PaymentConfirmed;
import com.bethere.payment.PaymentNotifications;
import org.apache.rocketmq.client.consumer.listener.ConsumeConcurrentlyStatus;
import org.apache.rocketmq.common.message.MessageExt;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mysql.MySQLContainer;

/** 在真实平台库从消息交付到 SQL 记录物理会话，验证跨组件事务和故障恢复。 */
@Testcontainers
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
@SpringBootTest(properties = { "bethere.background.mode=isolated", "spring.datasource.hikari.connection-timeout=500",
        "spring.datasource.hikari.minimum-idle=2", "spring.datasource.hikari.maximum-pool-size=2",
        "bethere.database.ordinary.split=true", "bethere.database.ordinary.payment.minimum-idle=0",
        "bethere.database.ordinary.payment.maximum-pool-size=1", "bethere.database.ordinary.callback.minimum-idle=0",
        "bethere.database.ordinary.callback.maximum-pool-size=1", "bethere.background.lock-order.maximum-pool-size=1",
        "bethere.background.lock-order.minimum-idle=0",
        "bethere.purchase.receipt-secret=fixture-integration-isolation-secret-32",
        "bethere.background.issue-ticket.maximum-pool-size=1", "bethere.background.issue-ticket.minimum-idle=0" })
class ConsumerIsolationIT {
    /** 本类独享可建测试触发器的 MySQL。 */
    @Container
    static final MySQLContainer MYSQL = new MySQLContainer("mysql:8.0")
            .withCommand("--log-bin-trust-function-creators=1");
    /** 测试签名器与消费端使用同一密钥。 */
    @Autowired
    com.bethere.purchase.PurchaseHandoff signer;
    /** 记录测试消息原号和实际场次的关联。 */
    private final java.util.Map<String, Long> holds = new java.util.HashMap<>();

    /** 真实 SDK 监听器调用的分派入口。 */
    @Autowired
    RocketMqLockConsumer consumer;
    /** 从实际配置重建客户端绑定的订阅。 */
    @Autowired
    ConsumerSettings settings;
    /** 本组的固定消费组名前缀。 */
    @Autowired
    LockDeliveryProperties delivery;
    /** HTTP 及定时任务使用的物理普通池。 */
    @Autowired
    @Qualifier("dataSource")
    DataSource ordinary;
    /** 每个独立消费组的实际池。 */
    @Autowired
    ConsumerDataSource routing;
    /** 平台共用的 JDBC 入口。 */
    @Autowired
    JdbcTemplate jdbc;
    /** 付款 HTTP 使用的账本及订单锁。 */
    @Autowired
    PaymentLedger payments;
    /** 经过实际路由的用户付款入口。 */
    @Autowired
    PaymentHttp paymentHttp;
    /** 渠道回调 HTTP 入口。 */
    @Autowired
    PaymentNotifications notices;

    /** 多次重建观察器模拟重启和重复死信。两次恢复均须有新死信，第三次转人工，错误签名单独留证。 */
    @Test
    void retainsRecoveryRoundsAcrossReaderRestarts() {
        var sender = org.mockito.Mockito.mock(OrderLockProducer.class);
        var outcomes = org.mockito.Mockito.mock(com.bethere.purchase.PurchaseRequestMapper.class);
        var limits = new DeadLetterSettings(java.time.Duration.ofSeconds(10), java.time.Duration.ofMinutes(1), 16, 2,
                128);
        var request = UUID.randomUUID();
        var original = new OrderLockMessage(request);
        var hold = new com.bethere.reservation.PurchaseReservation(100, 1, 3, request);
        String signed = signer.encode(hold, java.time.Instant.now(), "a".repeat(40));
        org.mockito.Mockito.when(sender.redrive(org.mockito.ArgumentMatchers.eq(original),
                org.mockito.ArgumentMatchers.eq(signed), org.mockito.ArgumentMatchers.anyInt()))
                .thenReturn(OrderLockProducer.SendResult.BREAKER_REJECTED, OrderLockProducer.SendResult.CONFIRMED);
        int[] rounds = { 0, 0, 1, 2, 0 };
        for (int i = 0; i < rounds.length; i++) {
            var worker = new LockDeadLetters(settings, delivery, limits, signer,
                    org.springframework.jdbc.core.simple.JdbcClient.create(jdbc), outcomes, sender,
                    com.bethere.admission.BreakerConfiguration.Bypass.INSTANCE,
                    org.mockito.Mockito.mock(com.bethere.observation.PurchasePipelineMetrics.class));
            var message = new MessageExt();
            message.setTags("LOCK_ORDER");
            message.setQueueOffset(i);
            message.setMsgId("test-" + i);
            message.setBody(request.toString().getBytes(StandardCharsets.UTF_8));
            message.putUserProperty(com.bethere.purchase.PurchaseHandoff.APPLICATION, i == 4 ? signed + "x" : signed);
            message.putUserProperty("BT_RECOVERY_ROUND", Integer.toString(rounds[i]));
            worker.register(message);
            worker.processDue();
            if (i == 0) {
                org.mockito.Mockito.verifyNoInteractions(sender);
            }
            jdbc.update("UPDATE lock_dead_letter SET due_at=UTC_TIMESTAMP(6) WHERE state='WAITING'");
            worker.processDue();
            if (i == 0) {
                assertThat(jdbc.queryForObject("""
                        SELECT COUNT(*) FROM lock_dead_letter WHERE queue_offset=0
                        AND state='WAITING' AND claimed_round IS NULL
                        """, Integer.class)).isOne();
            }
            worker.processDue();
        }
        org.mockito.Mockito.verify(sender, org.mockito.Mockito.times(2)).redrive(original, signed, 1);
        org.mockito.Mockito.verify(sender).redrive(original, signed, 2);
        org.mockito.Mockito.verifyNoMoreInteractions(sender);
        assertThat(jdbc.queryForList("SELECT state FROM lock_dead_letter ORDER BY queue_offset", String.class))
                .containsExactly("SENT", "DUPLICATE", "SENT", "MANUAL", "MANUAL");
    }

    /**
     * 将平台默认连接定向到本类的 Testcontainers 数据库。
     * @param properties Spring 启动属性
     */
    @DynamicPropertySource
    static void database(DynamicPropertyRegistry properties) {
        properties.add("spring.datasource.url", MYSQL::getJdbcUrl);
        properties.add("spring.datasource.username", MYSQL::getUsername);
        properties.add("spring.datasource.password", MYSQL::getPassword);
    }

    /**
     * 逐一占满专池和购票池，同一路等待超时，其余业务仍可执行真实 SQL。
     * @throws Exception 测试库无法借连接
     */
    @Test
    void exhaustedPoolOnlyBlocksItsOwnGroup() throws Exception {
        var lanes = List.of("LOCK_ORDER", PaymentConfirmed.TAG, ConsumerDataSource.PAYMENT,
                ConsumerDataSource.CALLBACK);
        try (var one = ordinary.getConnection(); var two = ordinary.getConnection()) {
            assertThatThrownBy(() -> jdbc.queryForObject("SELECT 1", Integer.class))
                    .isInstanceOf(org.springframework.jdbc.CannotGetJdbcConnectionException.class);
            for (String lane : lanes) {
                assertThat(ConsumerDataSource.deliver(lane, () -> jdbc.queryForObject("SELECT 1", Integer.class)))
                        .isOne();
            }
        }
        for (String blocked : lanes) {
            try (var held = routing.getResolvedDataSources().get(blocked).getConnection()) {
                assertThatThrownBy(
                        () -> ConsumerDataSource.deliver(blocked, () -> jdbc.queryForObject("SELECT 1", Integer.class)))
                        .isInstanceOf(org.springframework.jdbc.CannotGetJdbcConnectionException.class);
                for (String tag : lanes) {
                    if (!tag.equals(blocked)) {
                        assertThat(
                                ConsumerDataSource.deliver(tag, () -> jdbc.queryForObject("SELECT 1", Integer.class)))
                                .isOne();
                    }
                }
                assertThat(jdbc.queryForObject("SELECT 1", Integer.class)).isOne();
            }
        }
    }

    /**
     * 核对 MyBatis 锁票、HTTP 收悉、统一收款、出票与嵌套退款的实际 MySQL 会话。
     * 渠道回调取得收款结论，截止后的退款插入先失败再重放。
     * @throws Exception 并发任务超时或测试库无法借连接
     */
    @Test
    void routesBusinessWritesAndRollsBackFailedRefund() throws Exception {
        jdbc.execute("CREATE TABLE pool_audit(stage VARCHAR(32), cid BIGINT)");
        for (String[] trigger : List.of(new String[] { "locked", "INSERT", "ticket_order" },
                new String[] { "received", "INSERT", "ticket_payment_notice" },
                new String[] { "user_paid", "INSERT", "ticket_payment" },
                new String[] { "confirmed", "UPDATE", "ticket_payment_notice" },
                new String[] { "returned", "UPDATE", "inventory_bucket" },
                new String[] { "refund", "INSERT", "ticket_refund" },
                new String[] { "issued", "INSERT", "electronic_ticket" })) {
            jdbc.execute("CREATE TRIGGER audit_" + trigger[0] + " AFTER " + trigger[1] + " ON " + trigger[2]
                    + " FOR EACH ROW INSERT INTO pool_audit VALUES ('" + trigger[0] + "',CONNECTION_ID())");
        }
        long callback = session(ConsumerDataSource.CALLBACK);
        long userPayment = session(ConsumerDataSource.PAYMENT);
        long lock = session("LOCK_ORDER");
        long issue = session(PaymentConfirmed.TAG);
        jdbc.update("INSERT INTO organizer VALUES (1,'主办方')");
        jdbc.update("INSERT INTO audience_account VALUES (1,'观众')");
        for (long sessionId : List.of(21L, 22L)) {
            jdbc.update(
                    """
                            INSERT INTO ticket_session(id,organizer_id,publish_request_no,name,price_cents,total_quantity,bucket_count,
                                sale_start,sale_end,admission_start,admission_end,reservation_version,entry_state)
                            VALUES(?,1,?,'隔离测试',18000,1,1,1,UNIX_TIMESTAMP()+3600,1,UNIX_TIMESTAMP()+7200,1,'OPEN')
                            """,
                    sessionId, "p-" + sessionId);
            jdbc.update("INSERT INTO inventory_bucket VALUES(?,0,1)", sessionId);
            String request = UUID.randomUUID().toString();
            holds.put(request, sessionId);
            jdbc.update("UPDATE ticket_session SET redis_server_id=? WHERE id=?", "a".repeat(40), sessionId);
            assertThat(send(PaymentConfirmed.TAG, "LOCK_ORDER", request))
                    .isEqualTo(ConsumeConcurrentlyStatus.RECONSUME_LATER);
            assertThat(send("LOCK_ORDER", "LOCK_ORDER", request)).isEqualTo(ConsumeConcurrentlyStatus.CONSUME_SUCCESS);
            assertThat(sessions("locked")).containsOnly(lock);
            long id = jdbc.queryForObject("SELECT id FROM ticket_order WHERE session_id=?", Long.class, sessionId);
            var pending = (org.springframework.web.context.request.async.DeferredResult<?>) paymentHttp.pay(1, id,
                    new PaymentHttp.Attempt("attempt"));
            org.awaitility.Awaitility.await().atMost(java.time.Duration.ofSeconds(5)).until(pending::hasResult);
            var reply = (org.springframework.http.ResponseEntity<?>) pending.getResult();
            var start = (PaymentLedger.Progress) reply.getBody();
            assertThat(sessions("user_paid")).containsOnly(userPayment);
            var sending = payments.markSending(id, "attempt");
            String noticeId = UUID.randomUUID().toString();
            var paid = new ChannelProtocol.Statement(start.paymentId(), id, 18000, sending.deadline(), "PAID",
                    "attempt",
                    "PAID", UUID.randomUUID().toString(), sending.deadline().subtract(BigDecimal.ONE), null, null,
                    18000L, null);
            assertThat(notices.receive(new ChannelProtocol.Notice(noticeId, paid)).get(5, TimeUnit.SECONDS)
                    .getStatusCode().value()).isEqualTo(204);
            assertThat(sessions("received")).containsOnly(callback);
            var gate = new CountDownLatch(1);
            var close = CompletableFuture.supplyAsync(() -> {
                gate.countDown();
                return payments.cancel(id, 1L);
            });
            assertThat(gate.await(3, TimeUnit.SECONDS)).isTrue();
            assertThat(close.get(5, TimeUnit.SECONDS)).isEqualTo("PAID_PENDING_ISSUE");
            assertThat(sessions("confirmed")).containsOnly(callback);
            var event = new PaymentConfirmed(PaymentConfirmed.id(paid.paymentId()), 1, id, paid.paymentId(),
                    paid.attemptId(), paid.transactionId(), 18000, paid.paidAt());
            var wrongAttempt = new PaymentConfirmed(event.eventId(), 1, id, event.paymentId(), "foreign-attempt",
                    event.transactionId(), event.receivedCents(), event.paidAt());
            assertThat(sendEvent(wrongAttempt)).isEqualTo(ConsumeConcurrentlyStatus.RECONSUME_LATER);
            assertThat(
                    jdbc.queryForObject("SELECT COUNT(*) FROM electronic_ticket WHERE order_id=?", Integer.class, id))
                    .isZero();
            if (sessionId == 22) {
                jdbc.update(
                        "UPDATE ticket_session SET sale_end=2,admission_end=3,redis_server_id=REPEAT('a',40) WHERE id=?",
                        sessionId);
                jdbc.execute(
                        "CREATE TRIGGER fail_refund BEFORE INSERT ON ticket_refund FOR EACH ROW SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='test refund failure'");
                assertThat(sendEvent(event))
                        .isEqualTo(ConsumeConcurrentlyStatus.RECONSUME_LATER);
                assertThat(jdbc.queryForObject("SELECT status FROM ticket_order WHERE id=? AND returned_at IS NULL",
                        String.class, id)).isEqualTo("PAID_PENDING_ISSUE");
                assertThat(jdbc.queryForObject("SELECT remaining_quantity FROM inventory_bucket WHERE session_id=?",
                        Integer.class, sessionId)).isZero();
                assertThat(
                        jdbc.queryForObject("SELECT COUNT(*) FROM ticket_refund WHERE order_id=?", Integer.class, id))
                        .isZero();
                assertThat(jdbc.queryForObject(
                        "SELECT COUNT(*) FROM ticket_order WHERE id=? AND return_sync_due IS NOT NULL", Integer.class,
                        id)).isZero();
                jdbc.execute("DROP TRIGGER fail_refund");
            }
            for (int copy = 0; copy < 2; copy++) {
                assertThat(sendEvent(event))
                        .isEqualTo(ConsumeConcurrentlyStatus.CONSUME_SUCCESS);
            }
            assertThat(
                    jdbc.queryForObject("SELECT COUNT(*) FROM electronic_ticket WHERE order_id=?", Integer.class, id))
                    .isEqualTo(sessionId == 21 ? 1 : 0);
        }
        assertThat(sessions("issued")).containsExactly(issue);
        assertThat(sessions("returned")).containsExactly(lock, lock, issue);
        assertThat(sessions("refund")).containsExactly(issue);
    }

    /**
     * 用单连接专池直接读取物理连接编号。
     * @param tag 业务标签
     * @return MySQL 会话号
     * @throws Exception 测试库无法借连接或读取会话号
     */
    private long session(String tag) throws Exception {
        try (Connection c = routing.getResolvedDataSources().get(tag).getConnection()) {
            return connectionId(c);
        }
    }

    /**
     * 从借到的物理会话读取其 MySQL 编号。
     * @param c 正在使用的连接
     * @return 数据库分配的会话号
     * @throws java.sql.SQLException 无法获取会话编号
     */
    private static long connectionId(Connection c) throws java.sql.SQLException {
        try (var s = c.createStatement(); var r = s.executeQuery("SELECT CONNECTION_ID()")) {
            r.next();
            return r.getLong(1);
        }
    }

    /**
     * 读取数据库触发器记录的实际写入会话。
     * @param stage 写入阶段
     * @return 该阶段全部物理连接编号
     */
    private List<Long> sessions(String stage) {
        return jdbc.queryForList("SELECT cid FROM pool_audit WHERE stage=?", Long.class, stage);
    }

    /**
     * 使用真实监听器交付原资金事件。
     * @param event 本单已提交的资金事实
     * @return 业务确认或重试
     */
    private ConsumeConcurrentlyStatus sendEvent(PaymentConfirmed event) {
        var wire = new MessageExt();
        wire.setTags(PaymentConfirmed.TAG);
        wire.setKeys(event.eventId());
        wire.setBody(tools.jackson.databind.json.JsonMapper.builder().build().writeValueAsBytes(event));
        return consumer
                .dispatch(settings.subscriptions(delivery).stream().filter(s -> s.tag().equals(PaymentConfirmed.TAG))
                        .findFirst().orElseThrow(), wire);
    }

    /**
     * 调用真实监听器的分派逻辑。
     * @param groupTag 所选订阅的标签
     * @param messageTag 实际交付标签
     * @param id 消息原号
     * @return 业务处理后的 Broker 确认结果
     */
    private ConsumeConcurrentlyStatus send(String groupTag, String messageTag, String id) {
        var message = new MessageExt();
        message.setTags(messageTag);
        if ("LOCK_ORDER".equals(messageTag)) {
            var hold = new com.bethere.reservation.PurchaseReservation(holds.get(id), 1, 1, UUID.fromString(id));
            message.putUserProperty(com.bethere.purchase.PurchaseHandoff.APPLICATION,
                    signer.encode(hold, java.time.Instant.now(), "a".repeat(40)));
        }
        message.setBody(id.getBytes(StandardCharsets.UTF_8));
        return consumer.dispatch(settings.subscriptions(delivery).stream().filter(s -> s.tag().equals(groupTag))
                .findFirst().orElseThrow(), message);
    }
}
