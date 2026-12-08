package com.bethere.ticket;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BooleanSupplier;

import com.bethere.messaging.BusinessMessages;
import com.bethere.order.OrderInventoryReturn;
import com.bethere.payment.RefundSettlement;
import com.bethere.testing.TransactionTestDataSource;
import com.bethere.testing.TransactionTestDataSource.Fault;
import com.zaxxer.hikari.HikariDataSource;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.support.JdbcTransactionManager;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mysql.MySQLContainer;

/** 用 V1 至 V4 的独立 MySQL 验证出票、停止出票、丢回执与再次补投。 */
@Testcontainers
final class TicketIssuanceIT {
    /** 只承载本类数据的票务库。 */
    @Container
    private static final MySQLContainer MYSQL = new MySQLContainer("mysql:8.0").withDatabaseName("bethere_issue_test");
    /** 每笔原单独占场次，无需清除已有样本。 */
    private static final AtomicLong IDS = new AtomicLong(100);
    /** 允许在物理提交后丢弃确认。 */
    private static TransactionTestDataSource source;
    /** 独立连接用来核实已提交状态。 */
    private static JdbcTemplate jdbc;
    /** 复用实际出票和原桶返还事务。 */
    private static TicketIssuance issuance;

    /** 建平台空库并装配实际出票事务。用例只调用退款登记，未启动渠道或后台扫描。 */
    @BeforeAll
    static void prepare() {
        HikariDataSource pool = new HikariDataSource();
        pool.setJdbcUrl(MYSQL.getJdbcUrl());
        pool.setUsername(MYSQL.getUsername());
        pool.setPassword(MYSQL.getPassword());
        source = new TransactionTestDataSource(pool);
        Flyway.configure().dataSource(source).load().migrate();
        jdbc = new JdbcTemplate(source);
        var manager = new JdbcTransactionManager(source);
        var refunds = new RefundSettlement(new OrderInventoryReturn(jdbc), null, JdbcClient.create(jdbc), null, null,
                manager, 32, Duration.ofSeconds(10), Duration.ofSeconds(1));
        issuance = new TicketIssuance(jdbc, manager, refunds, new SimpleMeterRegistry());
        jdbc.update("INSERT INTO organizer(id,name) VALUES (2,'入场主办方')");
        jdbc.update("INSERT INTO audience_account(id,nickname) VALUES (3,'观众甲')");
    }

    /** 释放本类使用的测试池。 */
    @AfterAll
    static void closePool() {
        if (source != null) {
            source.close();
        }
    }

    /** 数据库已经出票却丢了确认，重放即使跨截止也只返回同一原票。 */
    @Test
    void recoversIssuedTicketAfterLostCommitAck() {
        long id = order(false, "PAID_PENDING_ISSUE", 18000);
        source.faultOnNextTransaction(Fault.COMMITTED_WITHOUT_ACK);
        assertThatThrownBy(() -> issuance.handle(Long.toString(id))).isInstanceOf(RuntimeException.class);
        long ticket = jdbc.queryForObject("SELECT id FROM electronic_ticket WHERE order_id=?", Long.class, id);
        jdbc.update("UPDATE ticket_session SET admission_end=UNIX_TIMESTAMP()-1 WHERE id=?", id);
        assertThat(issuance.handle(Long.toString(id))).isTrue();
        assertThat(jdbc.queryForList("SELECT id FROM electronic_ticket WHERE order_id=?", Long.class, id))
                .containsExactly(ticket);
        assertThat(balances(id)).containsExactly(1L, 0L);
        assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM ticket_refund WHERE order_id=?", Long.class, id)).isZero();
    }

    /** 已足额收款且入场已截止时，重复消费只返原来的 1 号桶并留下一个全额义务。 */
    @Test
    void returnsOnlyOriginalBucketAndRegistersOneRefund() {
        long id = order(true, "PAID_PENDING_ISSUE", 18000);
        assertThat(issuance.handle(Long.toString(id))).isTrue();
        assertThat(issuance.handle(Long.toString(id))).isTrue();
        assertThat(jdbc.queryForObject("SELECT status FROM ticket_order WHERE id=?", String.class, id))
                .isEqualTo("REFUND_PENDING");
        assertThat(balances(id)).containsExactly(1L, 1L);
        assertThat(jdbc.queryForList("SELECT amount_cents FROM ticket_refund WHERE order_id=?", Long.class, id))
                .containsExactly(18000L);
        assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM electronic_ticket WHERE order_id=?", Long.class, id))
                .isZero();
    }

    /** 即使收到重复出票任务，未付款、短款或截止才收款的原单均不能建票。 */
    @Test
    void requiresConfirmedTimelyFullAmount() {
        long unpaid = order(false, "AWAITING_PAYMENT", 0);
        long shortPaid = order(false, "PAID_PENDING_ISSUE", 17999);
        long late = order(false, "PAID_PENDING_ISSUE", 18000);
        jdbc.update("UPDATE ticket_payment SET paid_at=deadline WHERE order_id=?", late);
        assertThat(issuance.handle(Long.toString(unpaid))).isTrue();
        assertThat(issuance.handle(Long.toString(shortPaid))).isFalse();
        assertThat(issuance.handle(Long.toString(late))).isFalse();
        assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM electronic_ticket WHERE order_id IN (?,?,?)", Long.class,
                unpaid, shortPaid, late)).isZero();
        assertThat(balances(shortPaid)).containsExactly(1L, 0L);
    }

    /** 在已提交延期后模拟丢消息，重建扫描器并推进该行检查时刻，确认同号补投。 */
    @Test
    void recoversAfterPostponeWithoutDelivery() {
        long id = order(false, "PAID_PENDING_ISSUE", 18000);
        jdbc.update("UPDATE ticket_order SET next_retry_at=1 WHERE id=?", id);
        var sent = new ArrayList<String>();
        newScanner(sent).retryDue();
        assertThat(sent).containsExactly(Long.toString(id));
        newScanner(sent).retryDue();
        assertThat(sent).hasSize(1);
        jdbc.update("UPDATE ticket_order SET next_retry_at=1 WHERE id=?", id);
        newScanner(sent).retryDue();
        assertThat(sent).containsExactly(Long.toString(id), Long.toString(id));
        assertThat(issuance.handle(sent.getLast())).isTrue();
        assertThat(jdbc.queryForObject("SELECT next_retry_at IS NULL FROM ticket_order WHERE id=?", Boolean.class, id))
                .isTrue();
    }

    /**
     * 装配使用新发送器实例的补投器，记录延期成功的原号并模拟每次发送回复未知。
     * @param sent 记录到期原号的列表
     * @return 只在主动调用时执行一次扫描的恢复器
     */
    private static IssueRecovery newScanner(List<String> sent) {
        return new IssueRecovery(jdbc, new BusinessMessages() {
            /**
             * 首投在本测试的中断点以前已漏发。
             * @param kind 任务类别
             * @param id 原号
             */
            @Override
            public void first(String kind, String id) {
                throw new AssertionError("扫描器不应执行首投");
            }

            /**
             * 读取真实数据库中的延期结果并记录原号。若发送未知，待办保留至下次扫描。
             * @param kind 消息类别
             * @param id 原订单号
             * @param postpone 条件更新下次检查时刻
             * @return 模拟发送未获确认
             */
            @Override
            public boolean retry(String kind, String id, BooleanSupplier postpone) {
                assertThat(kind).isEqualTo("ISSUE_TICKET");
                if (postpone.getAsBoolean()) {
                    sent.add(id);
                }
                return false;
            }
        }, 64, Duration.ofSeconds(10), Duration.ofMillis(500));
    }

    /**
     * 预置一笔已从 1 号桶扣票的原订单，未付款时不建支付单。两桶初始各一张。
     * @param expired 场次是否已经到达入场截止
     * @param status 要核实的订单履约阶段
     * @param received 渠道确认的实收分数，零表示从未付款
     * @return 专属于本用例的订单号
     */
    private static long order(boolean expired, String status, int received) {
        long id = IDS.incrementAndGet();
        long now = jdbc.queryForObject("SELECT UNIX_TIMESTAMP()", Long.class);
        jdbc.update("""
                INSERT INTO ticket_session(id, organizer_id, publish_request_no, name, price_cents, total_quantity,
                  bucket_count, sale_start, sale_end, admission_start, admission_end, reservation_version, entry_state)
                VALUES(?,2,?,'测试场次',18000,2,2,?,?,?, ?,1,'OPEN')
                """, id, "publish-" + id, now - 1200, now - 700, now - 300, expired ? now - 1 : now + 600);
        jdbc.update("INSERT INTO inventory_bucket(session_id,bucket_no,remaining_quantity) VALUES(?,0,1),(?,1,0)",
                id, id);
        String request = java.util.UUID.randomUUID().toString();
        jdbc.update("""
                INSERT INTO purchase_request(request_id, session_id, account_id, reservation_version,
                        arrived_at, accepted_at, status, completed_at) VALUES(UUID_TO_BIN(?),?,3,1,?,?,'SUCCEEDED',?)
                """, request, id, now - 720, now - 719, now - 650);
        jdbc.update("""
                INSERT INTO ticket_order(id, purchase_request_id, session_id, account_id, source_bucket_no, price_cents,
                    locked_at, payment_window_seconds, payment_deadline, status)
                VALUES(?,UUID_TO_BIN(?),?,3,1,18000,?,600,?,?)
                """, id, request, id, now - 650, now - 50, status);
        if (received > 0) {
            jdbc.update("""
                    INSERT INTO ticket_payment(payment_id, order_id, amount_cents, deadline, transaction_id,
                        received_cents, paid_at, confirmed_at, possibly_sent)
                    VALUES(?,?,18000,?,?,?,?,?,TRUE)
                    """, "payment-" + id, id, now - 50, "charge-" + id, received, now - 60, now - 10);
        }
        return id;
    }

    /**
     * 从独立主库查询读取两个桶的实际余额。
     * @param sessionId 用例场次号
     * @return 按桶号顺序的已提交票额
     */
    private static List<Long> balances(long sessionId) {
        return jdbc.queryForList(
                "SELECT remaining_quantity FROM inventory_bucket WHERE session_id=? ORDER BY bucket_no",
                Long.class, sessionId);
    }
}
