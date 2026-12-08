package com.bethere.mock;

import static org.assertj.core.api.Assertions.*;
import java.math.BigDecimal;
import java.util.UUID;
import java.util.concurrent.*;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.*;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.web.server.ResponseStatusException;
import org.testcontainers.junit.jupiter.*;
import org.testcontainers.mysql.MySQLContainer;
import tools.jackson.databind.json.JsonMapper;

/** 在独立渠道 MySQL 用一两笔原单验证事务重放、关单墓碑、全额退款和并发尝试。 */
@Testcontainers
class ChannelLedgerIT {
    /** 本类共享的临时渠道库。 */
    @Container
    private static final MySQLContainer MYSQL = new MySQLContainer("mysql:8.0");
    /** 隔离账本的业务对象。 */
    private ChannelLedger ledger;
    /** 为每次业务调用独立持有数据库事务。 */
    private TransactionTemplate tx;
    /** 查询测试证据使用的数据库入口。 */
    private JdbcClient db;

    /** 从专用 V1 迁移初始化独立库，重新构建所有无状态处理器。 */
    @BeforeEach
    void connect() {
        var source = new DriverManagerDataSource(MYSQL.getJdbcUrl(), MYSQL.getUsername(), MYSQL.getPassword());
        var flyway = Flyway.configure().locations("classpath:db/channel").dataSource(source).load();
        flyway.migrate();
        assertThat(flyway.migrate().migrationsExecuted).isZero();
        tx = new TransactionTemplate(new DataSourceTransactionManager(source));
        db = JdbcClient.create(source);
        ledger = new ChannelLedger(db, JsonMapper.builder().build());
    }

    /** 保存旧拒付、后续原实收与唯一全额退款，跨处理器重建仍可按 P 查回。 */
    @Test
    void persistsEachAttemptAndOneRefund() {
        UUID p = UUID.randomUUID();
        var b = new ChannelProtocol.Binding(11, 18000, new BigDecimal("3100000000.123456789"));
        assertThat(tx.execute(t -> ledger.pay(p, "A1", b, true)).attemptResult()).isEqualTo("DECLINED");
        var paid = tx.execute(t -> ledger.pay(p, "A2", b, false));
        assertThat(paid.timelyPayment()).isTrue();
        assertThat(tx.execute(t -> ledger.pay(p, "A1", b, false)).attemptResult()).isEqualTo("DECLINED");
        assertThat(tx.execute(t -> ledger.pay(p, "A2", b, false)).transactionId()).isEqualTo(paid.transactionId());
        assertThatThrownBy(
                () -> tx.execute(t -> ledger.pay(p, "A2", new ChannelProtocol.Binding(11, 17999, b.deadline()), false)))
                .isInstanceOf(ResponseStatusException.class);
        assertThatThrownBy(
                () -> tx.execute(t -> ledger.pay(p, "A2", new ChannelProtocol.Binding(12, 18000, b.deadline()), false)))
                .isInstanceOf(ResponseStatusException.class);
        assertThatThrownBy(() -> tx
                .execute(t -> ledger.pay(p, "A2", new ChannelProtocol.Binding(11, 18000, BigDecimal.ONE), false)))
                .isInstanceOf(ResponseStatusException.class);
        assertThat(tx.execute(t -> ledger.close(p, b)).transactionId()).isEqualTo(paid.transactionId());
        var refund = new ChannelProtocol.Refund(paid.transactionId(), 18000);
        var first = tx.execute(t -> ledger.refund(p, refund));
        connect();
        assertThat(tx.execute(t -> ledger.refund(p, refund)).refundId()).isEqualTo(first.refundId());
        assertThat(ledger.query(p).status()).isEqualTo("REFUNDED");
        assertThat(db.sql("SELECT COUNT(*) FROM channel_notification WHERE payment_id=?").param(p.toString())
                .query(Integer.class).single()).isEqualTo(2);
    }

    /** 新拒付提交后记录一次，同号重放、关闭墓碑和事务回滚不计为新命中。
     * @param output 本次用例的日志
     */
    @Test
    @ExtendWith(OutputCaptureExtension.class)
    void countsOnlyCommittedNewDeclines(CapturedOutput output) {
        var p = UUID.randomUUID();
        var b = new ChannelProtocol.Binding(44, 18000, new BigDecimal("3100000000"));
        tx.execute(t -> {
            ledger.pay(p, "rolled-back", b, true);
            t.setRollbackOnly();
            return null;
        });
        tx.execute(t -> ledger.pay(p, "a", b, true));
        tx.execute(t -> ledger.pay(p, "a", b, true));
        tx.execute(t -> ledger.close(p, b));
        tx.execute(t -> ledger.pay(p, "after-close", b, true));
        var events = ChannelFaultHitTest.events(output);
        assertThat(events).hasSize(1);
        var event = events.get(0);
        assertThat(event.get("paymentId").asString()).isEqualTo(p.toString());
        assertThat(event.get("attemptId").asString()).isEqualTo("a");
        assertThat(event.get("operation").asString()).isEqualTo("pay");
        assertThat(event.get("mode").asString()).isEqualTo("DECLINE");
        assertThat(db.sql("SELECT notice_id FROM channel_notification WHERE payment_id=? AND attempt_id='a'")
                .param(p.toString()).query(String.class).single()).isEqualTo(event.get("noticeId").asString());
    }

    /** 先到的关闭指令会阻止迟到付款，截止时起不再创建实收。 */
    @Test
    void rejectsPaymentAfterCloseOrDeadline() {
        var p = UUID.randomUUID();
        var b = new ChannelProtocol.Binding(22, 18000, new BigDecimal("3100000000"));
        assertThat(tx.execute(t -> ledger.close(p, b)).status()).isEqualTo("CLOSED");
        assertThat(tx.execute(t -> ledger.pay(p, "late", b, false)).transactionId()).isNull();
        var expired = new ChannelProtocol.Binding(23, 18000, BigDecimal.ONE);
        assertThat(tx.execute(t -> ledger.pay(UUID.randomUUID(), "expired", expired, false)).attemptResult())
                .isEqualTo("CLOSED");
    }

    /** 同 P 两个尝试竞争最多产生一笔渠道实收。
     * @throws Exception 屏障、并发任务或等待结果失败
     */
    @Test
    void concurrentAttemptsShareOneSuccessfulTransaction() throws Exception {
        var p = UUID.randomUUID();
        var b = new ChannelProtocol.Binding(33, 18000, new BigDecimal("3100000000"));
        var barrier = new CyclicBarrier(2);
        try (var workers = Executors.newFixedThreadPool(2)) {
            Callable<String> pay = () -> {
                barrier.await(5, TimeUnit.SECONDS);
                return tx.execute(t -> ledger.pay(p, UUID.randomUUID().toString(), b, false)).transactionId();
            };
            var first = workers.submit(pay);
            var second = workers.submit(pay);
            assertThat(first.get(10, TimeUnit.SECONDS)).isEqualTo(second.get(10, TimeUnit.SECONDS));
        }
        assertThat(db.sql("SELECT COUNT(*) FROM channel_attempt WHERE payment_id=? AND result='PAID'")
                .param(p.toString()).query(Integer.class).single()).isEqualTo(1);
    }
}
