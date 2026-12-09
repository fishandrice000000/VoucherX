package com.bethere.mock;

import static org.assertj.core.api.Assertions.*;
import java.math.BigDecimal;
import java.net.InetSocketAddress;
import java.net.URI;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import com.sun.net.httpserver.HttpServer;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.*;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.*;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.junit.jupiter.*;
import org.testcontainers.mysql.MySQLContainer;
import tools.jackson.databind.json.JsonMapper;

/** 使用独立渠道 MySQL 和真实 HTTP 回执验证批量领取的锁、恢复与重试。 */
@Testcontainers
class CallbackDeliveryIT {
    /** 本测试类独占的渠道库。 */
    @Container
    private static final MySQLContainer MYSQL = new MySQLContainer("mysql:8.0");
    /** 渠道行和测试核对入口。 */
    private JdbcClient db;
    /** 用同一数据源打开独立领取和付款事务。 */
    private DataSourceTransactionManager transactions;
    /** 用真实付款事务写入通知。 */
    private ChannelLedger ledger;

    /** 初始化测试专用数据库，清除上一用例留下的待发送通知。 */
    @BeforeEach
    void setup() {
        var source = new DriverManagerDataSource(MYSQL.getJdbcUrl(), MYSQL.getUsername(), MYSQL.getPassword());
        Flyway.configure().dataSource(source).locations("classpath:db/channel").load().migrate();
        db = JdbcClient.create(source);
        db.sql("DELETE FROM channel_notification").update();
        transactions = new DataSourceTransactionManager(source);
        ledger = new ChannelLedger(db, JsonMapper.builder().build());
    }

    /** 为每个订单提交一笔收款及其通知。
     * @param order 该用例的独立订单号
     * @return 渠道分配的通知号
     */
    private String pay(long order) {
        var p = UUID.randomUUID();
        var binding = new ChannelProtocol.Binding(order, 18000, new BigDecimal("3100000000"));
        new TransactionTemplate(transactions).execute(t -> ledger.pay(p, "a", binding, false));
        return db.sql("SELECT notice_id FROM channel_notification WHERE payment_id=?").param(p.toString())
                .query(String.class).single();
    }

    /** 生成最多发送三次的调度器，初次领取后可供其他进程接续。
     * @param port HTTP 接收方端口
     * @return 独立调度器
     */
    private CallbackDelivery sender(int port) {
        var cb = new ChannelSettings.Callback(Duration.ofMillis(300), Duration.ofSeconds(1), 3,
                List.of(Duration.ofSeconds(2), Duration.ofSeconds(3)));
        return new CallbackDelivery(db, transactions, new ChannelSettings(URI.create("http://127.0.0.1:" + port),
                cb, Duration.ZERO, new ChannelSettings.FaultInjection(false, "", List.of())));
    }

    /** 加锁的通知留给另一事务，未加锁的两条在同批提交，后一个领取者只能取剩余通知。
     * @throws Exception 领取阻塞超过两秒或线程执行失败
     */
    @Test
    void skipsLockedRowsAndCommitsOnlySelectedAttempts() throws Exception {
        String held = pay(1);
        String second = pay(2);
        String third = pay(3);
        var worker = sender(1);
        try (var pool = Executors.newSingleThreadExecutor()) {
            new TransactionTemplate(transactions).executeWithoutResult(t -> {
                db.sql("SELECT notice_id FROM channel_notification WHERE notice_id=? FOR UPDATE").param(held)
                        .query(String.class).single();
                var claimed = pool.submit(() -> worker.claim(2));
                assertThatCode(() -> assertThat(claimed.get(2, TimeUnit.SECONDS))
                        .extracting(CallbackDelivery.Due::noticeId).containsExactlyInAnyOrder(second, third))
                        .doesNotThrowAnyException();
            });
            assertThat(worker.claim(2)).extracting(CallbackDelivery.Due::noticeId).containsExactly(held);
            assertThat(worker.claim(2)).isEmpty();
        } finally {
            worker.shutdown();
        }
    }

    /** 领取后退出而未发送时，新进程按原号接续。混合批最后一次、普通重试和首发各自保留次数。
     */
    @Test
    void resumesCommittedClaimsWithMixedAttemptCounts() {
        String last = pay(4);
        var first = sender(1);
        try {
            assertThat(first.claim(1)).extracting(CallbackDelivery.Due::noticeId).containsExactly(last);
        } finally {
            first.shutdown();
        }
        var restarted = sender(1);
        try {
            assertThat(restarted.claim(3)).isEmpty();
            String retry = pay(5);
            db.sql("UPDATE channel_notification SET next_send_at=UTC_TIMESTAMP(6)").update();
            assertThat(restarted.claim(3)).hasSize(2);
            String fresh = pay(6);
            db.sql("UPDATE channel_notification SET next_send_at=UTC_TIMESTAMP(6)").update();
            assertThat(restarted.claim(3)).extracting(CallbackDelivery.Due::noticeId, CallbackDelivery.Due::sentCount)
                    .containsExactlyInAnyOrder(tuple(last, 2), tuple(retry, 1), tuple(fresh, 0));
            assertThat(db.sql("SELECT notice_id FROM channel_notification WHERE next_send_at IS NULL AND sent_count=3")
                    .query(String.class).list()).containsExactly(last);
            assertThat(restarted.claim(3)).isEmpty();
        } finally {
            restarted.shutdown();
        }
    }

    /** 批内任一通知的更新失败，整批不会消耗发送机会。 */
    @Test
    void rollsBackWholeClaimOnWriteFailure() {
        pay(7);
        String retry = pay(8);
        db.sql("UPDATE channel_notification SET sent_count=1 WHERE notice_id=?").param(retry).update();
        var worker = sender(1);
        db.sql("ALTER TABLE channel_notification ADD CONSTRAINT reject_claim CHECK (sent_count<2)").update();
        try {
            assertThatThrownBy(() -> worker.claim(2)).isInstanceOf(org.springframework.dao.DataAccessException.class);
            assertThat(db.sql("SELECT sent_count FROM channel_notification").query(Integer.class).list())
                    .containsExactlyInAnyOrder(0, 1);
        } finally {
            db.sql("ALTER TABLE channel_notification DROP CHECK reject_claim").update();
            worker.shutdown();
        }
    }

    /** 对方第一次拒收后设置失败退避，第二次发送相同内容并确认，确认后不再领取。
     * @throws Exception 本机 HTTP 服务无法绑定可用端口
     */
    @Test
    void retriesSameNotificationAndPersistsAcknowledgement() throws Exception {
        String id = pay(9);
        var http = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        var bodies = new CopyOnWriteArrayList<String>();
        var calls = new AtomicInteger();
        http.createContext("/", exchange -> {
            try (exchange) {
                bodies.add(
                        new String(exchange.getRequestBody().readAllBytes(), java.nio.charset.StandardCharsets.UTF_8));
                exchange.sendResponseHeaders(calls.incrementAndGet() == 1 ? 503 : 204, -1);
            }
        });
        http.start();
        var worker = sender(http.getAddress().getPort());
        try {
            worker.deliver(worker.claim(1).getFirst());
            assertThat(worker.claim(1)).isEmpty();
            assertThat(
                    db.sql("SELECT TIMESTAMPDIFF(MICROSECOND,UTC_TIMESTAMP(6),next_send_at) FROM channel_notification")
                            .query(Long.class).single())
                    .isBetween(1L, 2_000_000L);
            db.sql("UPDATE channel_notification SET next_send_at=UTC_TIMESTAMP(6)").update();
            worker.deliver(worker.claim(1).getFirst());
            assertThat(bodies).hasSize(2);
            assertThat(bodies.getFirst()).contains(id).isEqualTo(bodies.getLast());
            assertThat(db.sql("SELECT notice_id FROM channel_notification WHERE acknowledged=TRUE AND sent_count=2")
                    .query(String.class).single()).isEqualTo(id);
            assertThat(worker.claim(1)).isEmpty();
        } finally {
            worker.shutdown();
            http.stop(0);
        }
    }
}
