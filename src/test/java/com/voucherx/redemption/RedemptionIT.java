package com.voucherx.redemption;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.config.BeanPostProcessor;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Primary;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceUtils;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mysql.MySQLContainer;

import com.voucherx.VoucherXApplication;
import com.voucherx.claim.ClaimQueryService;
import com.voucherx.common.ResultUnavailableException;
import com.voucherx.coupon.grant.CouponGrantMessage;
import com.voucherx.coupon.grant.CouponGrantProducer;
import com.voucherx.reservation.RedisReservationVersionStore;
import com.voucherx.testing.TransactionTestDataSource;
import com.voucherx.testing.TransactionTestDataSource.Fault;
import com.mysql.cj.jdbc.JdbcConnection;
import com.zaxxer.hikari.HikariDataSource;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

/** 通过真实商家 HTTP 和隔离 MySQL 核对核销事务、迁移及两个连接池的边界。 */
@Testcontainers
@SpringBootTest(classes = { VoucherXApplication.class,
        RedemptionIT.Fixtures.class }, webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = {
                "spring.profiles.active=test",
                "spring.datasource.hikari.maximum-pool-size=2",
                "spring.datasource.hikari.minimum-idle=0",
                "spring.datasource.hikari.connection-timeout=500",
                "mybatis-plus.configuration.default-statement-timeout=2",
                "voucherx.database.ordinary.connect-timeout-millis=1200",
                "voucherx.database.ordinary.socket-timeout-millis=3500",
                "voucherx.redemption.database.maximum-pool-size=2",
                "voucherx.redemption.database.connection-timeout=500ms",
                "voucherx.dev-auth.credentials[0].token=cashier",
                "voucherx.dev-auth.credentials[0].role=MERCHANT",
                "voucherx.dev-auth.credentials[0].merchant-id=101",
                "voucherx.dev-auth.credentials[1].token=other-cashier",
                "voucherx.dev-auth.credentials[1].role=MERCHANT",
                "voucherx.dev-auth.credentials[1].merchant-id=102",
                "voucherx.dev-auth.credentials[2].token=customer",
                "voucherx.dev-auth.credentials[2].role=USER",
                "voucherx.dev-auth.credentials[2].user-id=103"
        })
final class RedemptionIT {

    /** 专供 V3 升级与核销验收用的 MySQL。 */
    @Container
    private static final MySQLContainer MYSQL = new MySQLContainer("mysql:8.0")
            .withCommand("--log-bin-trust-function-creators=1");

    /** 商家的核销路由，提交和查询使用相同路径。 */
    private static final String PATH = "/api/merchant/redemptions";

    /** 一次核销允许抵扣的最早时刻。 */
    private static final Instant START = Instant.parse("2030-01-01T10:00:00Z");

    /** 窗口结束后新消费不可核销。 */
    private static final Instant END = START.plusSeconds(3600);

    /** 包含纳秒小数的窗口内到达时刻。 */
    private static final Instant DURING = START.plusNanos(123_456_789);

    /** 用于窗口故障用例的可变入口时刻。 */
    private static final AtomicReference<Instant> NOW = new AtomicReference<>(DURING);

    /** 指定用例在真实插入前后挂接的同步点。 */
    private static final AtomicReference<InsertHook> INSERT = new AtomicReference<>();

    /** 每份夹具用独立活动、来源申请和券，保留其他用例的成功记录。 */
    private static final AtomicLong IDS = new AtomicLong(10_000);

    /** 在 V3 数据库创建，供真实应用执行 V4 后核销。 */
    private static final long HISTORICAL_COUPON = 9_000;

    /** 实际商家 HTTP 监听端口。 */
    @LocalServerPort
    private int port;

    /** 从默认普通数据源核实跨事务可见的事实。 */
    @Autowired
    private JdbcTemplate jdbc;

    /** 普通池中的生产原号查询服务，供执行时限回归。 */
    @Autowired
    private ClaimQueryService claimQueries;

    /** 默认数据源，隔离用例用它占满普通池。 */
    @Autowired
    @Qualifier("dataSource")
    private HikariDataSource ordinaryPool;

    /** 将指定故障注入实际核销连接。 */
    @Autowired
    @Qualifier("redemptionDataSource")
    private TransactionTestDataSource redemptionPool;

    /** 连接真实应用端口的客户端。 */
    private final HttpClient http = HttpClient.newHttpClient();

    /** 生成无法被 JSON 转义误读的核销输入，读取公开回执。 */
    private final ObjectMapper json = new ObjectMapper();

    /** 由 JUnit 创建每个用例实例。 */
    RedemptionIT() {
    }

    /**
     * 使用 Flyway 正常安装 V3，保留一张已发券，再让应用启动迁移至 V4。
     *
     * @param properties 连接同一隔离数据库的应用属性
     */
    @DynamicPropertySource
    static void prepareV3(DynamicPropertyRegistry properties) {
        String url = MYSQL.getJdbcUrl();
        String username = MYSQL.getUsername();
        String password = MYSQL.getPassword();
        var fixture = new DriverManagerDataSource(url, username, password);
        Flyway.configure().dataSource(fixture).target("3").load().migrate();
        var jdbc = new JdbcTemplate(fixture);
        jdbc.update("INSERT INTO merchant (id, name) VALUES (101, '南门奶茶'), (102, '北门面包')");
        jdbc.update("INSERT INTO `user` (id, nickname) VALUES (103, '测试顾客')");
        insertIssuedCoupon(jdbc, 101, HISTORICAL_COUPON);
        properties.add("spring.datasource.url", () -> "jdbc:mysql://127.0.0.1:1/test");
        properties.add("spring.datasource.hikari.jdbc-url", () -> withConflictingTimeouts(url));
        properties.add("spring.datasource.username", () -> username);
        properties.add("spring.datasource.password", () -> password);
    }

    /**
     * 给实际地址保留一个普通 JDBC 选项，并附上与池配置冲突的超时。
     *
     * @param url Testcontainers 提供的 MySQL 地址
     * @return 带额外选项的同一主库地址
     */
    private static String withConflictingTimeouts(String url) {
        return url + (url.contains("?") ? "&" : "?") + "connectTimeout=17000&socketTimeout=18000&tcpKeepAlive=false";
    }

    /** 恢复入口时刻和专用池故障状态。 */
    @BeforeEach
    void resetInputs() {
        NOW.set(DURING);
        INSERT.set(null);
        redemptionPool.faultOnNextTransaction(null);
    }

    /**
     * 让两笔 HTTP 请求都通过读取检查并真实写唯一索引，按原号与券的关系核对败方结果。
     *
     * @param scenario 同券同号、同券异号或异券同号
     * @throws Exception 无法执行并发 HTTP 或取得客户端结果
     */
    @ParameterizedTest
    @ValueSource(strings = { "same", "different-number", "different-coupon" })
    void arbitratesTwoCashiersAtTheUniqueKeys(String scenario) throws Exception {
        long left = issue(101);
        long right = scenario.equals("different-coupon") ? issue(101) : left;
        String leftNo = "race-" + left;
        String rightNo = scenario.equals("different-number") ? leftNo + "-another" : leftNo;
        var barrier = new CyclicBarrier(2);
        INSERT.set((row, insert) -> {
            if (row.couponId() == left || row.couponId() == right) {
                barrier.await(3, TimeUnit.SECONDS);
            }
            insert.run();
        });

        Reply first;
        Reply second;
        try (var callers = Executors.newVirtualThreadPerTaskExecutor()) {
            var firstCall = callers.submit(() -> redeem(left, leftNo, "cashier"));
            var secondCall = callers.submit(() -> redeem(right, rightNo, "cashier"));
            first = firstCall.get(12, TimeUnit.SECONDS);
            second = secondCall.get(12, TimeUnit.SECONDS);
        }
        assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM coupon_redemption WHERE coupon_id IN (?, ?)",
                Long.class, left, right)).isOne();
        if (scenario.equals("same")) {
            assertThat(first.status()).isEqualTo(200);
            assertThat(second.status()).isEqualTo(200);
            assertThat(second.body()).isEqualTo(first.body());
        } else {
            assertThat(List.of(first.status(), second.status())).containsExactlyInAnyOrder(200, 409);
            Reply loser = first.status() == 409 ? first : second;
            assertThat(loser.code())
                    .isEqualTo(scenario.equals("different-number") ? "ALREADY_REDEEMED" : "REQUEST_CONFLICT");
            assertThat(loser.body().path("requestNo").isMissingNode()).isTrue();
        }
        Reply winner = first.status() == 200 ? first : second;
        NOW.set(END.plusSeconds(5));
        String winnerNo = winner.body().path("requestNo").stringValue();
        long winnerCoupon = winner.body().path("couponId").longValue();
        for (int replay = 0; replay < 10; replay++) {
            assertThat(redeem(winnerCoupon, winnerNo, "cashier").body()).isEqualTo(winner.body());
        }
        assertThat(find(winnerNo, "cashier").body()).isEqualTo(winner.body());
    }

    /**
     * 模拟 MySQL 实际提交及实际回滚后丢失确认，核对跨截止时的查询和重提。
     *
     * @throws Exception 无法执行隔离 HTTP 请求
     */
    @Test
    void resolvesBothCommitOutcomesAcrossTheUseDeadline() throws Exception {
        long committed = issue(101);
        long rolledBack = issue(101);
        String committedNo = "committed-" + committed;
        String rolledBackNo = "rolled-back-" + rolledBack;
        Instant original = END.minusNanos(1);
        NOW.set(original);

        redemptionPool.faultOnNextTransaction(Fault.COMMITTED_WITHOUT_ACK);
        assertProblem(redeem(committed, committedNo, "cashier"), 503, "OUTCOME_UNKNOWN");
        redemptionPool.faultOnNextTransaction(Fault.ROLLED_BACK_WITHOUT_ACK);
        assertProblem(redeem(rolledBack, rolledBackNo, "cashier"), 503, "OUTCOME_UNKNOWN");
        assertThat(rowsFor(committed)).isOne();
        assertThat(rowsFor(rolledBack)).isZero();

        NOW.set(END);
        Reply found = find(committedNo, "cashier");
        assertThat(found.status()).isEqualTo(200);
        assertThat(found.cacheControl()).isEqualTo("no-store");
        assertThat(Instant.parse(found.body().path("redeemedAt").stringValue())).isEqualTo(original);
        assertThat(redeem(committed, committedNo, "cashier").body()).isEqualTo(found.body());
        assertProblem(find(rolledBackNo, "cashier"), 404, "REDEMPTION_NOT_FOUND");
        assertProblem(redeem(rolledBack, rolledBackNo, "cashier"), 409, "EXPIRED");
    }

    /**
     * 重复键败方确认回滚但暂时无法争取到复查连接时保留原号。
     *
     * @throws Exception 无法协调两笔真实核销事务
     */
    @Test
    void distinguishesFailedConflictRecheckFromUnknownCommit() throws Exception {
        long coupon = issue(101);
        String number = "recheck-" + coupon;
        var barrier = new CyclicBarrier(2);
        INSERT.set((row, insert) -> {
            if (row.couponId() == coupon) {
                barrier.await(3, TimeUnit.SECONDS);
            }
            insert.run();
        });
        redemptionPool.faultOnNextTransaction(Fault.REPLAY_BORROW_UNAVAILABLE);
        try (var callers = Executors.newVirtualThreadPerTaskExecutor()) {
            var left = callers.submit(() -> redeem(coupon, number, "cashier"));
            var right = callers.submit(() -> redeem(coupon, number, "cashier"));
            Reply first = left.get(8, TimeUnit.SECONDS);
            Reply second = right.get(8, TimeUnit.SECONDS);
            assertThat(List.of(first.status(), second.status())).containsExactlyInAnyOrder(200, 503);
            Reply loser = first.status() == 503 ? first : second;
            assertProblem(loser, 503, "TEMPORARILY_UNAVAILABLE");
            Reply winner = first.status() == 200 ? first : second;
            assertThat(find(number, "cashier").body()).isEqualTo(winner.body());
            assertThat(rowsFor(coupon)).isOne();
        }
    }

    /**
     * 实际 INSERT 已命中券主键，随后断开回滚会话。新的专用池事务查回获胜记录。
     *
     * @throws Exception 无法执行实际 MySQL 写入或 HTTP 核对
     */
    @Test
    void replaysWinnerEvenWhenRollbackConnectionIsLost() throws Exception {
        long coupon = issue(101);
        String number = "duplicate-disconnect-" + coupon;
        INSERT.set((row, insert) -> {
            jdbc.update(
                    "INSERT INTO coupon_redemption (coupon_id, merchant_id, request_no, redeemed_at) VALUES (?,?,?,?)",
                    coupon, 101, number.getBytes(StandardCharsets.UTF_8), DURING.getEpochSecond());
            disconnectAfterInsertFailure(insert);
        });
        Reply replay = redeem(coupon, number, "cashier");
        assertThat(replay.status()).as(replay.body().toString()).isEqualTo(200);
        assertThat(find(number, "cashier").body()).isEqualTo(replay.body());
        assertThat(rowsFor(coupon)).isOne();
    }

    /**
     * 记下实际事务的 MySQL 会话，在 INSERT 明确失败后杀掉该会话并把首因交回事务管理器。
     *
     * @param insert 原 Mapper 的实际写入
     * @throws Exception 无法读取会话编号或注入回滚故障
     */
    private void disconnectAfterInsertFailure(Runnable insert) throws Exception {
        var connection = DataSourceUtils.getConnection(redemptionPool);
        try (var statement = connection.createStatement();
                var result = statement.executeQuery("SELECT CONNECTION_ID()")) {
            assertThat(result.next()).isTrue();
            long session = result.getLong(1);
            try {
                insert.run();
            } catch (DataAccessException first) {
                jdbc.execute("KILL CONNECTION " + session);
                throw first;
            }
        } finally {
            DataSourceUtils.releaseConnection(connection, redemptionPool);
        }
    }

    /**
     * 事务已写但尚未提交时 GET 允许暂未查到。截止后重提只按该次到达校验。
     *
     * @throws Exception 无法协调第一笔事务与其原号查询
     */
    @Test
    void keepsOriginalArrivalWhenCommitCompletesAfterTheDeadline() throws Exception {
        long coupon = issue(101);
        String number = "in-flight-" + coupon;
        var inserted = new CountDownLatch(1);
        var resumeCommit = new CountDownLatch(1);
        INSERT.set((row, insert) -> {
            insert.run();
            if (row.couponId() == coupon) {
                inserted.countDown();
                assertThat(resumeCommit.await(6, TimeUnit.SECONDS)).isTrue();
            }
        });

        Instant original = END.minusNanos(1);
        NOW.set(original);
        try (var callers = Executors.newSingleThreadExecutor()) {
            var pending = callers.submit(() -> redeem(coupon, number, "cashier"));
            try {
                assertThat(inserted.await(5, TimeUnit.SECONDS)).isTrue();
                NOW.set(END);
                assertProblem(find(number, "cashier"), 404, "REDEMPTION_NOT_FOUND");
                assertProblem(redeem(coupon, number, "cashier"), 409, "EXPIRED");
                assertThat(rowsFor(coupon)).isZero();
            } finally {
                resumeCommit.countDown();
            }
            Reply completed = pending.get(8, TimeUnit.SECONDS);
            assertThat(completed.status()).isEqualTo(200);
            assertThat(Instant.parse(completed.body().path("redeemedAt").stringValue())).isEqualTo(original);
            assertThat(find(number, "cashier").body()).isEqualTo(completed.body());
        }
    }

    /**
     * 两个方向耗尽连接，确认核销提交和查询只使用专用池。
     *
     * @throws Exception 无法借出连接、执行 HTTP 或恢复连接容量
     */
    @Test
    void isolatesBothRedemptionOperationsFromTheOrdinaryPool() throws Exception {
        long original = issue(101);
        long coupon = issue(101);
        String recordedNo = "pool-success-" + original;
        String newNo = "pool-new-" + coupon;
        assertThat(redeem(original, recordedNo, "cashier").status()).isEqualTo(200);

        try (var first = ordinaryPool.getConnection();
                var second = ordinaryPool.getConnection();
                var callers = Executors.newVirtualThreadPerTaskExecutor()) {
            assertThat(ordinaryPool.getHikariPoolMXBean().getActiveConnections()).isEqualTo(2);
            var submit = callers.submit(() -> redeem(coupon, newNo, "cashier"));
            var query = callers.submit(() -> find(recordedNo, "cashier"));
            assertThat(submit.get(8, TimeUnit.SECONDS).status()).isEqualTo(200);
            assertThat(query.get(8, TimeUnit.SECONDS).status()).isEqualTo(200);
        }

        long blocked = issue(101);
        String blockedNo = "pool-full-" + blocked;
        try (var first = redemptionPool.getConnection(); var second = redemptionPool.getConnection()) {
            long started = System.nanoTime();
            assertProblem(redeem(blocked, blockedNo, "cashier"), 503, "TEMPORARILY_UNAVAILABLE");
            assertThat(Duration.ofNanos(System.nanoTime() - started)).isBetween(Duration.ofMillis(400),
                    Duration.ofSeconds(4));
            var query = find(newNo, "cashier");
            assertProblem(query, 503, "TEMPORARILY_UNAVAILABLE");
            assertThat(query.cacheControl()).isEqualTo("no-store");
            assertThat(rowsFor(blocked)).isZero();
        }
        assertThat(redeem(blocked, blockedNo, "cashier").status()).isEqualTo(200);
    }

    /**
     * 目标端口接受 TCP 连接但始终没有 MySQL 握手。首次请求在借用预算内结束。
     *
     * @throws Exception 无法建立隔离监听或组装实际核销服务
     */
    @Test
    void boundsTheFirstBorrowWhenMySqlHandshakeStalls() throws Exception {
        try (var hanging = new ServerSocket(0, 4, InetAddress.getByName("127.0.0.1"));
                var source = new HikariDataSource()) {
            hanging.setSoTimeout(2000);
            source.setJdbcUrl("jdbc:mysql://127.0.0.1:" + hanging.getLocalPort() + "/test");
            source.setUsername("test");
            var config = new RedemptionDatabaseConfig();
            var limits = new RedemptionDatabaseProperties(2, 0, Duration.ofMillis(600), 2, 4);
            try (var pool = (HikariDataSource) config.redemptionDataSource(source, limits, false)) {
                var service = new MySqlRedemptionService(config.redemptionMapper(pool, limits),
                        config.redemptionTransactionManager(pool), new com.voucherx.observation.ClaimPipelineMetrics(
                                new io.micrometer.core.instrument.simple.SimpleMeterRegistry(),
                                java.time.Clock.systemUTC()));
                long start = System.nanoTime();
                assertThat(service.redeem(new RedeemCouponCommand(101, 1, "cold-first", DURING)))
                        .isEqualTo(RedemptionResult.Problem.UNAVAILABLE);
                assertThat(Duration.ofNanos(System.nanoTime() - start))
                        .isBetween(Duration.ofMillis(450), Duration.ofMillis(1450));
                try (var connection = hanging.accept()) {
                    assertThat(connection.isConnected()).isTrue();
                }
            }
        }
    }

    /**
     * 专池的最低空闲数进入实际 Hikari 配置，共享分支沿用普通池。
     * @throws Exception 无法从实际数据源读取 Hikari 配置
     */
    @Test
    void appliesMinimumIdleOnlyToTheDedicatedPool() throws Exception {
        var config = new RedemptionDatabaseConfig();
        var limits = new RedemptionDatabaseProperties(2, 2, Duration.ofSeconds(1), 2, 4);
        try (var dedicated = (HikariDataSource) config.redemptionDataSource(ordinaryPool, limits, false)) {
            assertThat(dedicated.getMinimumIdle()).isEqualTo(2);
            assertThat(dedicated.getMaximumPoolSize()).isEqualTo(2);
            assertThat(config.redemptionDataSource(ordinaryPool, limits, true).unwrap(HikariDataSource.class))
                    .isSameAs(ordinaryPool);
            assertThat(ordinaryPool.getMinimumIdle()).isZero();
        }
        assertThatThrownBy(() -> new RedemptionDatabaseProperties(2, -1, Duration.ofSeconds(1), 2, 4))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new RedemptionDatabaseProperties(2, 3, Duration.ofSeconds(1), 2, 4))
                .isInstanceOf(IllegalArgumentException.class);
    }

    /**
     * 用真实 JDBC 连接验证两池参数能覆盖 URL 超时，并保留其他连接选项。
     *
     * @throws Exception 无法创建实际 MySQL 连接或读取驱动属性
     */
    @Test
    void appliesConfiguredDriverTimeoutsBeforeFirstPhysicalConnection() throws Exception {
        try (var ordinary = ordinaryPool.getConnection(); var source = new HikariDataSource()) {
            var ordinaryDriver = ordinary.unwrap(JdbcConnection.class).getPropertySet();
            assertThat(ordinaryDriver.getIntegerProperty("connectTimeout").getValue()).isEqualTo(1200);
            assertThat(ordinary.getNetworkTimeout()).isEqualTo(3500);
            source.setJdbcUrl(withConflictingTimeouts(MYSQL.getJdbcUrl()));
            source.setUsername(MYSQL.getUsername());
            source.setPassword(MYSQL.getPassword());
            var config = new RedemptionDatabaseConfig();
            var limits = new RedemptionDatabaseProperties(2, 0, Duration.ofSeconds(1), 2, 4);
            try (var pool = (HikariDataSource) config.redemptionDataSource(source, limits, false);
                    var redemption = pool.getConnection()) {
                var driver = redemption.unwrap(JdbcConnection.class).getPropertySet();
                assertThat(driver.getIntegerProperty("connectTimeout").getValue()).isEqualTo(4000);
                assertThat(redemption.getNetworkTimeout()).isEqualTo(4000);
                assertThat(driver.getBooleanProperty("tcpKeepAlive").getValue()).isFalse();
                assertThat(redemption.getCatalog()).isEqualTo(MYSQL.getDatabaseName());
            }
        }
    }

    /**
     * 普通池查询在表锁解除前主动超时，连接归还后仍可查回同一原号。
     *
     * @throws Exception 无法取得隔离表锁或查询超时结果
     */
    @Test
    void boundsOrdinaryClaimQueriesWhileTheTableIsLocked() throws Exception {
        long coupon = issue(101);
        String sourceId = jdbc.queryForObject("SELECT BIN_TO_UUID(claim_request_id) FROM user_coupon WHERE id=?",
                String.class, coupon);
        var id = UUID.fromString(sourceId);
        var observer = new DriverManagerDataSource(MYSQL.getJdbcUrl(), MYSQL.getUsername(), MYSQL.getPassword());
        try (var blocker = observer.getConnection();
                var lock = blocker.createStatement();
                var caller = Executors.newVirtualThreadPerTaskExecutor()) {
            lock.execute("LOCK TABLES claim_request WRITE");
            try {
                long start = System.nanoTime();
                var query = caller.submit(() -> send("GET", "/api/claims/" + id, "customer", ""));
                assertProblem(query.get(5, TimeUnit.SECONDS), 503, "TEMPORARILY_UNAVAILABLE");
                assertThat(Duration.ofNanos(System.nanoTime() - start))
                        .isBetween(Duration.ofMillis(1400), Duration.ofSeconds(5));
                assertThat(ordinaryPool.getHikariPoolMXBean().getActiveConnections()).isZero();
            } finally {
                lock.execute("UNLOCK TABLES");
            }
        }
        assertThat(claimQueries.findForUser(103, id).orElseThrow().coupon().id()).isEqualTo(coupon);
    }

    /**
     * 核销写入因外键等待真实行锁超时，整个事务回滚，原号保留可重提。
     *
     * @throws Exception 无法在两条连接上验证核销锁超时
     */
    @Test
    void boundsRowLockWaitAndAllowsRetry() throws Exception {
        long coupon = issue(101);
        String number = "lock-" + coupon;
        try (var blocker = ordinaryPool.getConnection();
                var query = blocker.prepareStatement("SELECT id FROM user_coupon WHERE id = ? FOR UPDATE")) {
            blocker.setAutoCommit(false);
            query.setLong(1, coupon);
            try (var row = query.executeQuery()) {
                assertThat(row.next()).isTrue();
                assertProblem(redeem(coupon, number, "cashier"), 503, "TEMPORARILY_UNAVAILABLE");
                assertThat(rowsFor(coupon)).isZero();
            } finally {
                blocker.rollback();
            }
        }
        assertThat(redeem(coupon, number, "cashier").status()).isEqualTo(200);
    }

    /**
     * 注入实际 INSERT 内部错误，覆盖后续回滚成功或断连时的 500、零写入与重提。
     *
     * @param breakRollback 是否在实际写入明确失败后断开该会话
     * @throws Exception 无法执行隔离 HTTP 请求
     */
    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void exposesInternalWriteFailureOnlyAsAUniformError(boolean breakRollback) throws Exception {
        long coupon = issue(101);
        String number = "internal-" + coupon;
        jdbc.execute("""
                CREATE TRIGGER redemption_fixture_failure BEFORE INSERT ON coupon_redemption FOR EACH ROW
                SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'redemption fixture insert failure'
                """);
        if (breakRollback) {
            INSERT.set((row, insert) -> disconnectAfterInsertFailure(insert));
        }
        try {
            Reply reply = redeem(coupon, number, "cashier");
            assertProblem(reply, 500, "INTERNAL_ERROR");
            assertThat(reply.body().toString()).doesNotContain("fixture");
            assertThat(rowsFor(coupon)).isZero();
        } finally {
            INSERT.set(null);
            jdbc.execute("DROP TRIGGER redemption_fixture_failure");
        }
        assertThat(redeem(coupon, number, "cashier").status()).isEqualTo(200);
    }

    /**
     * 检查两个商家的号可独立使用，未授权请求与非法输入各有稳定答复。
     *
     * @throws Exception 无法执行请求和验证回执
     */
    @Test
    void validatesOwnershipOriginalBytesAndTimeWindow() throws Exception {
        long left = issue(101);
        long right = issue(102);
        String exact = "券".repeat(42) + " V";
        assertThat(redeem(left, exact, null).status()).isEqualTo(401);
        assertProblem(redeem(left, exact, "customer"), 403, "FORBIDDEN");
        assertProblem(redeem(left, exact, "other-cashier"), 404, "INVALID_COUPON");
        assertProblem(redeem(Long.MAX_VALUE, exact, "other-cashier"), 404, "INVALID_COUPON");
        assertProblem(redeem(left, exact + "a", "cashier"), 400, "INVALID_REQUEST");
        assertProblem(find(exact + "a", "cashier"), 400, "INVALID_REQUEST");
        assertProblem(find(" ", "cashier"), 400, "INVALID_REQUEST");
        assertProblem(send("POST", PATH, "cashier", "{\"couponId\":1.3,\"requestNo\":\"bad\"}"), 400,
                "INVALID_REQUEST");
        assertProblem(send("GET", PATH, "cashier", ""), 400, "INVALID_REQUEST");
        NOW.set(START.minusNanos(1));
        assertProblem(redeem(left, exact, "cashier"), 409, "NOT_YET_VALID");
        NOW.set(START);
        assertThat(redeem(left, exact, "cashier").status()).isEqualTo(200);
        assertThat(find(exact, "cashier").body().path("requestNo").stringValue()).isEqualTo(exact);
        assertProblem(find("券".repeat(42) + " v", "cashier"), 404, "REDEMPTION_NOT_FOUND");
        assertProblem(find(exact, "other-cashier"), 404, "REDEMPTION_NOT_FOUND");
        assertThat(redeem(right, exact, "other-cashier").status()).isEqualTo(200);
        NOW.set(END);
        assertProblem(redeem(left, "new-" + left, "cashier"), 409, "ALREADY_REDEEMED");
        assertThat(jdbc.queryForObject("SELECT OCTET_LENGTH(request_no) FROM coupon_redemption WHERE coupon_id = ?",
                Integer.class, left)).isEqualTo(128);
    }

    /**
     * 在 V4 核销 V3 已有券，另启应用并证明 Redis 和 MQ 不可达时仍能核销和查回。
     *
     * @throws Exception 无法执行 HTTP 或主库回查
     */
    @Test
    void upgradesV3AndReadsHistoricalCouponAfterAnotherApplicationStart() throws Exception {
        String original = "before-v4";
        Reply redeemed = redeem(HISTORICAL_COUPON, original, "cashier");
        assertThat(redeemed.status()).isEqualTo(200);
        assertThat(rowsFor(HISTORICAL_COUPON)).isOne();
        assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM flyway_schema_history WHERE version = '4' AND success",
                Long.class)).isOne();

        try (var restart = new SpringApplicationBuilder(VoucherXApplication.class).web(WebApplicationType.NONE)
                .run("--spring.datasource.url=" + MYSQL.getJdbcUrl(),
                        "--spring.datasource.username=" + MYSQL.getUsername(),
                        "--spring.datasource.password=" + MYSQL.getPassword(), "--voucherx.claim.redis.timeout=250ms",
                        "--voucherx.claim.redis.uri=redis://127.0.0.1:1",
                        "--voucherx.claim.delivery.send-timeout=250ms",
                        "--voucherx.claim.delivery.nameserver=127.0.0.1:1")) {
            assertThatThrownBy(restart.getBean(RedisReservationVersionStore.class)::serverId)
                    .isInstanceOf(ResultUnavailableException.class);
            try (var send = restart.getBean(CouponGrantProducer.class)
                    .tryAcquireSend(new CouponGrantMessage(UUID.randomUUID())).orElseThrow()) {
                assertThat(send.send()).isNotEqualTo(CouponGrantProducer.SendResult.CONFIRMED);
            }
            RedemptionService service = restart.getBean(RedemptionService.class);
            assertThat(service.findForMerchant(101, original))
                    .contains(new RedemptionReceipt(original, HISTORICAL_COUPON, DURING));
            long another = issue(101);
            var command = new RedeemCouponCommand(101, another, "dependencies-unavailable", DURING);
            var receipt = new RedemptionReceipt(command.requestNo(), another, DURING);
            assertThat(service.redeem(command)).isEqualTo(new RedemptionResult.Succeeded(receipt, true));
            assertThat(service.findForMerchant(101, command.requestNo())).contains(receipt);
            assertThat(jdbc.queryForObject("SELECT status FROM claim_request WHERE activity_id = ?", String.class,
                    HISTORICAL_COUPON)).isEqualTo("SUCCEEDED");
            assertThat(jdbc.queryForObject("SELECT remaining_quantity FROM stock_bucket WHERE activity_id = ?",
                    Long.class, HISTORICAL_COUPON)).isZero();
        }
    }

    /**
     * 创建一张与活动、来源申请和库存一致的券夹具。
     *
     * @param merchantId 发券商家
     * @return 本用例专用的券号
     */
    private long issue(long merchantId) {
        long couponId = IDS.incrementAndGet();
        insertIssuedCoupon(jdbc, merchantId, couponId);
        return couponId;
    }

    /**
     * 按 V3 仍可读取的数据形状预置一场活动及其已发出的券。
     *
     * @param jdbc 连接实际 MySQL 的测试写入工具
     * @param merchantId 活动和券归属的商家
     * @param id 专用活动号及券号
     */
    private static void insertIssuedCoupon(JdbcTemplate jdbc, long merchantId, long id) {
        String request = UUID.randomUUID().toString();
        jdbc.update(
                """
                        INSERT INTO coupon_activity (id, merchant_id, publish_request_no, name, face_value_cents,
                            total_quantity, bucket_count, claim_start, claim_end, use_start, use_end, reservation_version, entry_state)
                        VALUES (?, ?, ?, '核销活动', 500, 1, 1, ?, ?, ?, ?, 1, 'OPEN')
                        """,
                id, merchantId, "publish-" + id, START.minusSeconds(3600).getEpochSecond(), END.getEpochSecond(),
                START.getEpochSecond(), END.getEpochSecond());
        jdbc.update("INSERT INTO stock_bucket (activity_id, bucket_no, remaining_quantity) VALUES (?, 0, 0)", id);
        jdbc.update(
                """
                        INSERT INTO claim_request
                            (request_id, activity_id, user_id, reservation_version, arrived_at, accepted_at, status, completed_at)
                        VALUES (UUID_TO_BIN(?), ?, 103, 1, ?, ?, 'SUCCEEDED', ?)
                        """,
                request, id, START.getEpochSecond(), START.getEpochSecond(), START.getEpochSecond());
        jdbc.update("""
                INSERT INTO user_coupon (id, claim_request_id, user_id, activity_id, granted_at)
                VALUES (?, UUID_TO_BIN(?), 103, ?, ?)
                """, id, request, id, START.getEpochSecond());
    }

    /**
     * 读独立连接当前看到的核销成功记录数。
     *
     * @param couponId 需要核验的券
     * @return 已提交的该券核销记录数
     */
    private long rowsFor(long couponId) {
        return jdbc.queryForObject("SELECT COUNT(*) FROM coupon_redemption WHERE coupon_id = ?", Long.class, couponId);
    }

    /**
     * 发起 POST 核销。
     *
     * @param couponId 待核销的券号
     * @param requestNo 由商家保存的原号
     * @param token 当前测试身份凭据，可为空
     * @return 公开 HTTP 回执
     * @throws Exception 无法执行 HTTP 或解析回执
     */
    private Reply redeem(long couponId, String requestNo, String token) throws Exception {
        var body = json.createObjectNode().put("couponId", couponId).put("requestNo", requestNo);
        return send("POST", PATH, token, body.toString());
    }

    /**
     * 发起带原号的 GET 核销查询。
     *
     * @param requestNo 商家保存的原号
     * @param token 当前测试商家凭据
     * @return 查询答复
     * @throws Exception 无法执行 HTTP 或解析回执
     */
    private Reply find(String requestNo, String token) throws Exception {
        return send("GET", PATH + "?requestNo=" + URLEncoder.encode(requestNo, StandardCharsets.UTF_8), token, "");
    }

    /**
     * 向真实应用发送请求，读状态、缓存头和正文。
     *
     * @param method HTTP 方法
     * @param path 目标路径与可选查询参数
     * @param token 当前测试身份令牌，无认证场景为空
     * @param body POST 正文或 GET 的空串
     * @return 可由测试核对的公开结果
     * @throws Exception 无法执行 HTTP 或解析 JSON
     */
    private Reply send(String method, String path, String token, String body) throws Exception {
        var request = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + path))
                .timeout(Duration.ofSeconds(8)).header("Content-Type", "application/json");
        if (token != null) {
            request.header("Authorization", "Bearer " + token);
        }
        var response = http.send(request.method(method, HttpRequest.BodyPublishers.ofString(body)).build(),
                HttpResponse.BodyHandlers.ofString());
        return new Reply(response.statusCode(), json.readTree(response.body()),
                response.headers().firstValue("Cache-Control").orElse(""));
    }

    /**
     * 核对业务错误的 HTTP 状态和公开代码。
     *
     * @param reply 当前 HTTP 结果
     * @param status 期望的 HTTP 状态
     * @param code 期望的公开错误码
     */
    private static void assertProblem(Reply reply, int status, String code) {
        assertThat(reply.status()).as(reply.body().toString()).isEqualTo(status);
        assertThat(reply.code()).isEqualTo(code);
    }

    /**
     * 一次商家 HTTP 结果。
     *
     * @param status 响应状态
     * @param body 已解析的回执或错误
     * @param cacheControl 服务器返回的缓存声明
     */
    private record Reply(int status, JsonNode body, String cacheControl) {

        /**
         * 读取业务错误码。
         *
         * @return 公开错误码或成功答复中的空串
         */
        String code() {
            return body.path("code").asString();
        }
    }

    /** 包裹单条真实 INSERT 的同步点。 */
    @FunctionalInterface
    private interface InsertHook {

        /**
         * 在需要观察的行上协调写入时刻，交给原 Mapper 实际执行。
         *
         * @param row 此次核销写入
         * @param insert 原 MyBatis Mapper 的写入操作
         * @throws Exception 测试线程未能按时同步
         */
        void write(CouponRedemption row, Runnable insert) throws Exception;
    }

    /** 用可控时钟和连接代理观测真实的 MySQL 事务及窗口边界。 */
    @TestConfiguration(proxyBeanMethods = false)
    static class Fixtures {

        /** 由 Spring 创建核销验收夹具。 */
        Fixtures() {
        }

        /**
         * 装配使用用例设定时刻的入口时钟。
         *
         * @return 核销 HTTP 的专用测试时钟
         */
        @Bean
        @Primary
        Clock redemptionClock() {
            return new Clock() {

                /**
                 * 报告核销测试使用的固定时区。
                 *
                 * @return UTC 时区
                 */
                @Override
                public ZoneId getZone() {
                    return ZoneOffset.UTC;
                }

                /**
                 * 以同一测试瞬间构造指定时区的时钟。
                 *
                 * @param zone 目标时区
                 * @return 对该时刻的指定时区视图
                 */
                @Override
                public Clock withZone(ZoneId zone) {
                    return Clock.fixed(instant(), zone);
                }

                /**
                 * 读取测试设定的 HTTP 到达时刻。
                 *
                 * @return 当前核销入口时刻
                 */
                @Override
                public Instant instant() {
                    return NOW.get();
                }
            };
        }

        /**
         * 为真实专用池及核销 Mapper 装配隔离测试探针。
         *
         * @return 只拦截核销数据源及 Mapper 的后处理器
         */
        @Bean
        static BeanPostProcessor redemptionFaults() {
            return new BeanPostProcessor() {

                /**
                 * 包装核销连接及插入步骤，普通池用于独立读取事务事实。
                 *
                 * @param bean 刚完成初始化的 Bean
                 * @param beanName Spring 容器中的 Bean 名
                 * @return 核销探针或其他业务的原 Bean
                 */
                @Override
                public Object postProcessAfterInitialization(Object bean, String beanName) {
                    if ("redemptionDataSource".equals(beanName) && bean instanceof HikariDataSource pool) {
                        return new TransactionTestDataSource(pool);
                    }
                    if (bean instanceof RedemptionMapper mapper) {
                        return Proxy.newProxyInstance(RedemptionMapper.class.getClassLoader(),
                                new Class<?>[] { RedemptionMapper.class }, (proxy, method, args) -> {
                                    InsertHook hook = INSERT.get();
                                    if (hook != null && method.getName().equals("insert")) {
                                        CouponRedemption row = (CouponRedemption) args[0];
                                        hook.write(row, () -> mapper.insert(row));
                                        return null;
                                    }
                                    try {
                                        return method.invoke(mapper, args);
                                    } catch (InvocationTargetException failure) {
                                        throw failure.getCause();
                                    }
                                });
                    }
                    return bean;
                }
            };
        }
    }
}
