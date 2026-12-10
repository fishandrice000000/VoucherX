package com.bethere.checkin;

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
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Primary;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.support.JdbcTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.jdbc.datasource.DataSourceUtils;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mysql.MySQLContainer;

import com.bethere.BeThereApplication;
import com.bethere.testing.TransactionTestDataSource;
import com.bethere.testing.TransactionTestDataSource.Fault;
import com.mysql.cj.jdbc.JdbcConnection;
import com.zaxxer.hikari.HikariDataSource;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

/** 通过真实主办方 HTTP 和隔离 MySQL 核对验票事务、迁移及两个连接池的边界。 */
@Testcontainers
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
@SpringBootTest(classes = { BeThereApplication.class,
        CheckInIT.Fixtures.class }, webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = {
                "spring.profiles.active=test",
                "spring.datasource.hikari.maximum-pool-size=2",
                "spring.datasource.hikari.minimum-idle=0",
                "spring.datasource.hikari.connection-timeout=500",
                "mybatis-plus.configuration.default-statement-timeout=2",
                "bethere.database.ordinary.connect-timeout-millis=1200",
                "bethere.database.ordinary.socket-timeout-millis=3500",
                "bethere.check-in.datasource.hikari.maximum-pool-size=2",
                "bethere.check-in.datasource.hikari.connection-timeout=500ms",
                "bethere.dev-auth.credentials[0].token=cashier",
                "bethere.dev-auth.credentials[0].role=ORGANIZER",
                "bethere.dev-auth.credentials[0].organizer-id=101",
                "bethere.dev-auth.credentials[1].token=other-cashier",
                "bethere.dev-auth.credentials[1].role=ORGANIZER",
                "bethere.dev-auth.credentials[1].organizer-id=102",
                "bethere.dev-auth.credentials[2].token=customer",
                "bethere.dev-auth.credentials[2].role=USER",
                "bethere.dev-auth.credentials[2].user-id=103"
        })
final class CheckInIT {

    /** 专供验票组件验收的 MySQL。 */
    @Container
    private static final MySQLContainer MYSQL = new MySQLContainer("mysql:8.0").withDatabaseName("bethere_checkin_test")
            .withCommand("--log-bin-trust-function-creators=1");

    /** 主办方的验票路由，提交和查询使用相同路径。 */
    private static final String PATH = "/api/organizer/check-ins";

    /** 一次验票允许入场的最早时刻。 */
    private static final Instant START = Instant.parse("2030-01-01T10:00:00Z");

    /** 窗口结束后新入场请求不可验票。 */
    private static final Instant END = START.plusSeconds(3600);

    /** 包含纳秒小数的窗口内到达时刻。 */
    private static final Instant DURING = START.plusNanos(123_456_789);

    /** 用于窗口故障用例的可变入口时刻。 */
    private static final AtomicReference<Instant> NOW = new AtomicReference<>(DURING);

    /** 指定用例在真实插入前后挂接的同步点。 */
    private static final AtomicReference<InsertHook> INSERT = new AtomicReference<>();

    /** 每份夹具用独立场次、来源申请和票，保留其他用例的成功记录。 */
    private static final AtomicLong IDS = new AtomicLong(10_000);

    /** 测试数据库内保留的已出票原单。 */
    private static final long HISTORICAL_TICKET = 9_000;

    /** 实际主办方 HTTP 监听端口。 */
    @LocalServerPort
    private int port;

    /** 从默认普通数据源核实跨事务可见的事实。 */
    @Autowired
    private JdbcTemplate jdbc;

    /** 默认数据源，隔离用例用它占满普通池。 */
    @Autowired
    @Qualifier("dataSource")
    private HikariDataSource ordinaryPool;

    /** 将指定故障注入实际验票连接。 */
    @Autowired
    @Qualifier("checkinDataSource")
    private TransactionTestDataSource checkinPool;

    /** 连接真实应用端口的客户端。 */
    private final HttpClient http = HttpClient.newHttpClient();

    /** 生成无法被 JSON 转义误读的验票输入，读取公开回执。 */
    private final ObjectMapper json = new ObjectMapper();

    /** 由 JUnit 创建每个用例实例。 */
    CheckInIT() {
    }

    /**
     * 正常安装平台迁移并置入已出票原单，供随后通过真实 HTTP 验票。
     *
     * @param properties 连接同一隔离数据库的应用属性
     */
    @DynamicPropertySource
    static void prepareV4(DynamicPropertyRegistry properties) {
        String url = MYSQL.getJdbcUrl();
        String username = MYSQL.getUsername();
        String password = MYSQL.getPassword();
        var fixture = new DriverManagerDataSource(url, username, password);
        Flyway.configure().dataSource(fixture).target("4").load().migrate();
        var jdbc = new JdbcTemplate(fixture);
        jdbc.update("INSERT INTO organizer (id, name) VALUES (101, '南门剧院'), (102, '北门剧院')");
        jdbc.update("INSERT INTO audience_account (id, nickname) VALUES (103, '测试观众')");
        insertIssuedTicket(jdbc, 101, HISTORICAL_TICKET);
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
        checkinPool.faultOnNextTransaction(null);
    }

    /**
     * 让两笔 HTTP 请求都通过读取检查并真实写唯一索引，按原号与票的关系核对败方结果。
     *
     * @param scenario 同票同号、同票异号或异票同号
     * @throws Exception 无法执行并发 HTTP 或取得客户端结果
     */
    @ParameterizedTest
    @ValueSource(strings = { "same", "different-number", "different-ticket" })
    void arbitratesTwoCashiersAtTheUniqueKeys(String scenario) throws Exception {
        long left = issue(101);
        long right = scenario.equals("different-ticket") ? issue(101) : left;
        String leftNo = "race-" + left;
        String rightNo = scenario.equals("different-number") ? leftNo + "-another" : leftNo;
        var barrier = new CyclicBarrier(2);
        INSERT.set((row, insert) -> {
            if (row.ticketId() == left || row.ticketId() == right) {
                barrier.await(3, TimeUnit.SECONDS);
            }
            insert.run();
        });

        Reply first;
        Reply second;
        try (var callers = Executors.newVirtualThreadPerTaskExecutor()) {
            var firstCall = callers.submit(() -> checkIn(left, leftNo, "cashier"));
            var secondCall = callers.submit(() -> checkIn(right, rightNo, "cashier"));
            first = firstCall.get(12, TimeUnit.SECONDS);
            second = secondCall.get(12, TimeUnit.SECONDS);
        }
        assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM ticket_checkin WHERE ticket_id IN (?, ?)",
                Long.class, left, right)).isOne();
        if (scenario.equals("same")) {
            assertThat(first.status()).isEqualTo(200);
            assertThat(second.status()).isEqualTo(200);
            assertThat(second.body()).isEqualTo(first.body());
        } else {
            assertThat(List.of(first.status(), second.status())).containsExactlyInAnyOrder(200, 409);
            Reply loser = first.status() == 409 ? first : second;
            assertThat(loser.code())
                    .isEqualTo(scenario.equals("different-number") ? "ALREADY_CHECKED_IN" : "REQUEST_CONFLICT");
            assertThat(loser.body().path("requestNo").isMissingNode()).isTrue();
        }
        Reply winner = first.status() == 200 ? first : second;
        NOW.set(END.plusSeconds(5));
        String winnerNo = winner.body().path("requestNo").stringValue();
        long winnerTicket = winner.body().path("ticketId").longValue();
        for (int replay = 0; replay < 10; replay++) {
            assertThat(checkIn(winnerTicket, winnerNo, "cashier").body()).isEqualTo(winner.body());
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

        checkinPool.faultOnNextTransaction(Fault.COMMITTED_WITHOUT_ACK);
        assertProblem(checkIn(committed, committedNo, "cashier"), 503, "OUTCOME_UNKNOWN");
        checkinPool.faultOnNextTransaction(Fault.ROLLED_BACK_WITHOUT_ACK);
        assertProblem(checkIn(rolledBack, rolledBackNo, "cashier"), 503, "OUTCOME_UNKNOWN");
        assertThat(rowsFor(committed)).isOne();
        assertThat(rowsFor(rolledBack)).isZero();

        NOW.set(END);
        Reply found = find(committedNo, "cashier");
        assertThat(found.status()).isEqualTo(200);
        assertThat(found.cacheControl()).isEqualTo("no-store");
        assertThat(Instant.parse(found.body().path("checkedInAt").stringValue())).isEqualTo(original);
        assertThat(checkIn(committed, committedNo, "cashier").body()).isEqualTo(found.body());
        assertProblem(find(rolledBackNo, "cashier"), 404, "CHECK_IN_NOT_FOUND");
        assertProblem(checkIn(rolledBack, rolledBackNo, "cashier"), 409, "EXPIRED");
    }

    /**
     * 重复键败方确认回滚但暂时无法争取到复查连接时保留原号。
     *
     * @throws Exception 无法协调两笔真实验票事务
     */
    @Test
    void distinguishesFailedConflictRecheckFromUnknownCommit() throws Exception {
        long ticket = issue(101);
        String number = "recheck-" + ticket;
        var barrier = new CyclicBarrier(2);
        INSERT.set((row, insert) -> {
            if (row.ticketId() == ticket) {
                barrier.await(3, TimeUnit.SECONDS);
            }
            insert.run();
        });
        checkinPool.faultOnNextTransaction(Fault.REPLAY_BORROW_UNAVAILABLE);
        try (var callers = Executors.newVirtualThreadPerTaskExecutor()) {
            var left = callers.submit(() -> checkIn(ticket, number, "cashier"));
            var right = callers.submit(() -> checkIn(ticket, number, "cashier"));
            Reply first = left.get(8, TimeUnit.SECONDS);
            Reply second = right.get(8, TimeUnit.SECONDS);
            assertThat(List.of(first.status(), second.status())).containsExactlyInAnyOrder(200, 503);
            Reply loser = first.status() == 503 ? first : second;
            assertProblem(loser, 503, "TEMPORARILY_UNAVAILABLE");
            Reply winner = first.status() == 200 ? first : second;
            assertThat(find(number, "cashier").body()).isEqualTo(winner.body());
            assertThat(rowsFor(ticket)).isOne();
        }
    }

    /**
     * 实际 INSERT 已命中票主键，随后断开回滚会话。新的专用池事务查回获胜记录。
     *
     * @throws Exception 无法执行实际 MySQL 写入或 HTTP 核对
     */
    @Test
    void replaysWinnerEvenWhenRollbackConnectionIsLost() throws Exception {
        long ticket = issue(101);
        String number = "duplicate-disconnect-" + ticket;
        INSERT.set((row, insert) -> {
            // 独立事务代替先提交的终端，同时写入回执与原单入场状态。
            new TransactionTemplate(new JdbcTransactionManager(ordinaryPool)).executeWithoutResult(status -> {
                jdbc.update(
                        "INSERT INTO ticket_checkin (ticket_id, organizer_id, request_no, checked_in_at) VALUES (?,?,?,?)",
                        ticket, 101, number.getBytes(StandardCharsets.UTF_8), DURING.getEpochSecond());
                assertThat(jdbc.update("UPDATE ticket_order SET status='CHECKED_IN' WHERE id=? AND status='ISSUED'",
                        ticket)).isOne();
            });
            disconnectAfterInsertFailure(insert);
        });
        Reply replay = checkIn(ticket, number, "cashier");
        assertThat(replay.status()).as(replay.body().toString()).isEqualTo(200);
        assertThat(find(number, "cashier").body()).isEqualTo(replay.body());
        assertThat(rowsFor(ticket)).isOne();
    }

    /**
     * 记下实际事务的 MySQL 会话，在 INSERT 明确失败后杀掉该会话并把首因交回事务管理器。
     *
     * @param insert 原 Mapper 的实际写入
     * @throws Exception 无法读取会话编号或注入回滚故障
     */
    private void disconnectAfterInsertFailure(Runnable insert) throws Exception {
        var connection = DataSourceUtils.getConnection(checkinPool);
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
            DataSourceUtils.releaseConnection(connection, checkinPool);
        }
    }

    /**
     * 事务已写但尚未提交时 GET 允许暂未查到。截止后重提只按该次到达校验。
     *
     * @throws Exception 无法协调第一笔事务与其原号查询
     */
    @Test
    void keepsOriginalArrivalWhenCommitCompletesAfterTheDeadline() throws Exception {
        long ticket = issue(101);
        String number = "in-flight-" + ticket;
        var inserted = new CountDownLatch(1);
        var resumeCommit = new CountDownLatch(1);
        INSERT.set((row, insert) -> {
            insert.run();
            if (row.ticketId() == ticket) {
                inserted.countDown();
                assertThat(resumeCommit.await(6, TimeUnit.SECONDS)).isTrue();
            }
        });

        Instant original = END.minusNanos(1);
        NOW.set(original);
        try (var callers = Executors.newSingleThreadExecutor()) {
            var pending = callers.submit(() -> checkIn(ticket, number, "cashier"));
            try {
                assertThat(inserted.await(5, TimeUnit.SECONDS)).isTrue();
                NOW.set(END);
                assertProblem(find(number, "cashier"), 404, "CHECK_IN_NOT_FOUND");
                assertProblem(checkIn(ticket, number, "cashier"), 409, "EXPIRED");
                assertThat(rowsFor(ticket)).isZero();
            } finally {
                resumeCommit.countDown();
            }
            Reply completed = pending.get(8, TimeUnit.SECONDS);
            assertThat(completed.status()).isEqualTo(200);
            assertThat(Instant.parse(completed.body().path("checkedInAt").stringValue())).isEqualTo(original);
            assertThat(find(number, "cashier").body()).isEqualTo(completed.body());
        }
    }

    /**
     * 两个方向耗尽连接，确认验票提交和查询只使用专用池。
     *
     * @throws Exception 无法借出连接、执行 HTTP 或恢复连接容量
     */
    @Test
    void isolatesBothCheckInOperationsFromTheOrdinaryPool() throws Exception {
        long original = issue(101);
        long ticket = issue(101);
        String recordedNo = "pool-success-" + original;
        String newNo = "pool-new-" + ticket;
        assertThat(checkIn(original, recordedNo, "cashier").status()).isEqualTo(200);

        try (var first = ordinaryPool.getConnection();
                var second = ordinaryPool.getConnection();
                var callers = Executors.newVirtualThreadPerTaskExecutor()) {
            assertThat(ordinaryPool.getHikariPoolMXBean().getActiveConnections()).isEqualTo(2);
            var submit = callers.submit(() -> checkIn(ticket, newNo, "cashier"));
            var query = callers.submit(() -> find(recordedNo, "cashier"));
            assertThat(submit.get(8, TimeUnit.SECONDS).status()).isEqualTo(200);
            assertThat(query.get(8, TimeUnit.SECONDS).status()).isEqualTo(200);
        }

        long blocked = issue(101);
        String blockedNo = "pool-full-" + blocked;
        try (var first = checkinPool.getConnection(); var second = checkinPool.getConnection()) {
            long started = System.nanoTime();
            assertProblem(checkIn(blocked, blockedNo, "cashier"), 503, "TEMPORARILY_UNAVAILABLE");
            assertThat(Duration.ofNanos(System.nanoTime() - started)).isBetween(Duration.ofMillis(400),
                    Duration.ofSeconds(4));
            var query = find(newNo, "cashier");
            assertProblem(query, 503, "TEMPORARILY_UNAVAILABLE");
            assertThat(query.cacheControl()).isEqualTo("no-store");
            assertThat(rowsFor(blocked)).isZero();
        }
        assertThat(checkIn(blocked, blockedNo, "cashier").status()).isEqualTo(200);
    }

    /**
     * 目标端口接受 TCP 连接但始终没有 MySQL 握手。首次请求在借用预算内结束。
     *
     * @throws Exception 无法建立隔离监听或组装实际验票服务
     */
    @Test
    void boundsTheFirstBorrowWhenMySqlHandshakeStalls() throws Exception {
        try (var hanging = new ServerSocket(0, 4, InetAddress.getByName("127.0.0.1"));
                var source = new HikariDataSource()) {
            hanging.setSoTimeout(2000);
            source.setJdbcUrl("jdbc:mysql://127.0.0.1:" + hanging.getLocalPort() + "/test");
            source.setUsername("test");
            var config = new CheckInDatabaseConfig();
            var limits = new CheckInDatabaseProperties(2, 0, Duration.ofMillis(600), 2, 4);
            try (var pool = (HikariDataSource) config.checkinDataSource(source, limits, false)) {
                var service = new MySqlCheckInService(config.checkinMapper(pool, limits),
                        config.checkinTransactionManager(pool), new com.bethere.observation.PurchasePipelineMetrics(
                                new io.micrometer.core.instrument.simple.SimpleMeterRegistry(),
                                java.time.Clock.systemUTC()));
                long start = System.nanoTime();
                assertThat(service.checkIn(new CheckInCommand(101, 1, "cold-first", DURING)))
                        .isEqualTo(CheckInResult.Problem.UNAVAILABLE);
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
        var config = new CheckInDatabaseConfig();
        var limits = new CheckInDatabaseProperties(2, 2, Duration.ofSeconds(1), 2, 4);
        try (var dedicated = (HikariDataSource) config.checkinDataSource(ordinaryPool, limits, false)) {
            assertThat(dedicated.getMinimumIdle()).isEqualTo(2);
            assertThat(dedicated.getMaximumPoolSize()).isEqualTo(2);
            assertThat(config.checkinDataSource(ordinaryPool, limits, true).unwrap(HikariDataSource.class))
                    .isSameAs(ordinaryPool);
            assertThat(ordinaryPool.getMinimumIdle()).isZero();
        }
        assertThatThrownBy(() -> new CheckInDatabaseProperties(2, -1, Duration.ofSeconds(1), 2, 4))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new CheckInDatabaseProperties(2, 3, Duration.ofSeconds(1), 2, 4))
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
            var config = new CheckInDatabaseConfig();
            var limits = new CheckInDatabaseProperties(2, 0, Duration.ofSeconds(1), 2, 4);
            try (var pool = (HikariDataSource) config.checkinDataSource(source, limits, false);
                    var checkin = pool.getConnection()) {
                var driver = checkin.unwrap(JdbcConnection.class).getPropertySet();
                assertThat(driver.getIntegerProperty("connectTimeout").getValue()).isEqualTo(4000);
                assertThat(checkin.getNetworkTimeout()).isEqualTo(4000);
                assertThat(driver.getBooleanProperty("tcpKeepAlive").getValue()).isFalse();
                assertThat(checkin.getCatalog()).isEqualTo(MYSQL.getDatabaseName());
            }
        }
    }

    /**
     * 普通池查询在表锁解除前主动超时，连接归还后仍可查回同一原号。
     *
     * @throws Exception 无法取得隔离表锁或查询超时结果
     */
    @Test
    void boundsOrdinaryPurchaseQueriesWhileTheTableIsLocked() throws Exception {
        long ticket = issue(101);
        String sourceId = jdbc.queryForObject("SELECT BIN_TO_UUID(purchase_request_id) FROM ticket_order WHERE id=?",
                String.class, ticket);
        var id = UUID.fromString(sourceId);
        var observer = new DriverManagerDataSource(MYSQL.getJdbcUrl(), MYSQL.getUsername(), MYSQL.getPassword());
        try (var blocker = observer.getConnection();
                var lock = blocker.createStatement();
                var caller = Executors.newVirtualThreadPerTaskExecutor()) {
            lock.execute("LOCK TABLES ticket_order WRITE");
            try {
                long start = System.nanoTime();
                var query = caller.submit(() -> send("GET", "/api/purchase-requests/" + id, "customer", ""));
                assertProblem(query.get(5, TimeUnit.SECONDS), 503, "TEMPORARILY_UNAVAILABLE");
                assertThat(Duration.ofNanos(System.nanoTime() - start))
                        .isBetween(Duration.ofMillis(1400), Duration.ofSeconds(5));
            } finally {
                lock.execute("UNLOCK TABLES");
            }
        }
        Reply known = send("GET", "/api/purchase-requests/" + id, "customer", "");
        assertThat(known.status()).as(known.body().toString()).isEqualTo(200);
        assertThat(known.body().path("order").path("ticketId").longValue()).isEqualTo(ticket);
    }

    /**
     * 验票写入因外键等待真实行锁超时，整个事务回滚，原号保留可重提。
     *
     * @throws Exception 无法在两条连接上验证验票锁超时
     */
    @Test
    void boundsRowLockWaitAndAllowsRetry() throws Exception {
        long ticket = issue(101);
        String number = "lock-" + ticket;
        try (var blocker = ordinaryPool.getConnection();
                var query = blocker.prepareStatement("SELECT id FROM electronic_ticket WHERE id = ? FOR UPDATE")) {
            blocker.setAutoCommit(false);
            query.setLong(1, ticket);
            try (var row = query.executeQuery()) {
                assertThat(row.next()).isTrue();
                assertProblem(checkIn(ticket, number, "cashier"), 503, "TEMPORARILY_UNAVAILABLE");
                assertThat(rowsFor(ticket)).isZero();
            } finally {
                blocker.rollback();
            }
        }
        assertThat(checkIn(ticket, number, "cashier").status()).isEqualTo(200);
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
        long ticket = issue(101);
        String number = "internal-" + ticket;
        jdbc.execute("""
                CREATE TRIGGER checkin_fixture_failure BEFORE INSERT ON ticket_checkin FOR EACH ROW
                SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'checkin fixture insert failure'
                """);
        if (breakRollback) {
            INSERT.set((row, insert) -> disconnectAfterInsertFailure(insert));
        }
        try {
            Reply reply = checkIn(ticket, number, "cashier");
            assertProblem(reply, 500, "INTERNAL_ERROR");
            assertThat(reply.body().toString()).doesNotContain("fixture");
            assertThat(rowsFor(ticket)).isZero();
        } finally {
            INSERT.set(null);
            jdbc.execute("DROP TRIGGER checkin_fixture_failure");
        }
        assertThat(checkIn(ticket, number, "cashier").status()).isEqualTo(200);
    }

    /**
     * 检查两个主办方的号可独立使用，未授权请求与非法输入各有稳定答复。
     *
     * @throws Exception 无法执行请求和验证回执
     */
    @Test
    void validatesOwnershipOriginalBytesAndTimeWindow() throws Exception {
        long left = issue(101);
        long right = issue(102);
        String exact = "票".repeat(42) + " V";
        assertThat(checkIn(left, exact, null).status()).isEqualTo(401);
        assertProblem(checkIn(left, exact, "customer"), 403, "FORBIDDEN");
        assertProblem(checkIn(left, exact, "other-cashier"), 404, "INVALID_TICKET");
        assertProblem(checkIn(Long.MAX_VALUE, exact, "other-cashier"), 404, "INVALID_TICKET");
        assertProblem(checkIn(left, exact + "a", "cashier"), 400, "INVALID_REQUEST");
        assertProblem(find(exact + "a", "cashier"), 400, "INVALID_REQUEST");
        assertProblem(find(" ", "cashier"), 400, "INVALID_REQUEST");
        assertProblem(send("POST", PATH, "cashier", "{\"ticketId\":1.3,\"requestNo\":\"bad\"}"), 400,
                "INVALID_REQUEST");
        assertProblem(send("GET", PATH, "cashier", ""), 400, "INVALID_REQUEST");
        NOW.set(START.minusNanos(1));
        assertProblem(checkIn(left, exact, "cashier"), 409, "NOT_YET_VALID");
        NOW.set(START);
        // 验票请求在出票前一纳秒到达，即使读库时已见电子票，也不能留下早于出票的回执。
        jdbc.update("UPDATE electronic_ticket SET issued_at=? WHERE id=?",
                java.math.BigDecimal.valueOf(START.getEpochSecond()).add(new java.math.BigDecimal("0.000000001")),
                left);
        assertProblem(checkIn(left, exact, "cashier"), 409, "NOT_YET_VALID");
        NOW.set(START.plusNanos(1));
        assertThat(checkIn(left, exact, "cashier").status()).isEqualTo(200);
        assertThat(find(exact, "cashier").body().path("requestNo").stringValue()).isEqualTo(exact);
        assertProblem(find("票".repeat(42) + " v", "cashier"), 404, "CHECK_IN_NOT_FOUND");
        assertProblem(find(exact, "other-cashier"), 404, "CHECK_IN_NOT_FOUND");
        assertThat(checkIn(right, exact, "other-cashier").status()).isEqualTo(200);
        NOW.set(END);
        assertProblem(checkIn(left, "new-" + left, "cashier"), 409, "ALREADY_CHECKED_IN");
        assertThat(jdbc.queryForObject("SELECT OCTET_LENGTH(request_no) FROM ticket_checkin WHERE ticket_id = ?",
                Integer.class, left)).isEqualTo(128);
    }

    /**
     * 从新验票事务按主办方和原号复读成功回执，并核实原订单已经入场。
     * @throws Exception 无法通过测试 HTTP 调用验票或查询回执
     */
    @Test
    void preservesAdmissionAndOrderProgress() throws Exception {
        String number = "original-entrance";
        Reply first = checkIn(HISTORICAL_TICKET, number, "cashier");
        assertThat(first.status()).isEqualTo(200);
        assertThat(find(number, "cashier").body()).isEqualTo(first.body());
        assertThat(jdbc.queryForObject("SELECT status FROM ticket_order WHERE id = ?", String.class,
                HISTORICAL_TICKET)).isEqualTo("CHECKED_IN");
        assertThat(jdbc.queryForObject("SELECT remaining_quantity FROM inventory_bucket WHERE session_id = ?",
                Long.class, HISTORICAL_TICKET)).isZero();
    }

    /**
     * 创建一张与场次、来源申请和库存一致的票夹具。
     *
     * @param organizerId 发布场次的主办方
     * @return 本用例专用的票号
     */
    private long issue(long organizerId) {
        long ticketId = IDS.incrementAndGet();
        insertIssuedTicket(jdbc, organizerId, ticketId);
        return ticketId;
    }

    /**
     * 在同一测试库内预置场次、申请、已出票原订单和电子票。
     *
     * @param jdbc 连接实际 MySQL 的测试写入工具
     * @param organizerId 场次和票归属的主办方
     * @param id 专用场次号及票号
     */
    private static void insertIssuedTicket(JdbcTemplate jdbc, long organizerId, long id) {
        String request = UUID.randomUUID().toString();
        jdbc.update(
                """
                        INSERT INTO ticket_session (id, organizer_id, publish_request_no, name, price_cents,
                            total_quantity, bucket_count, sale_start, sale_end, admission_start, admission_end, reservation_version, entry_state)
                        VALUES (?, ?, ?, '验票场次', 500, 1, 1, ?, ?, ?, ?, 1, 'OPEN')
                        """,
                id, organizerId, "publish-" + id, START.minusSeconds(3600).getEpochSecond(), END.getEpochSecond(),
                START.getEpochSecond(), END.getEpochSecond());
        jdbc.update("INSERT INTO inventory_bucket (session_id, bucket_no, remaining_quantity) VALUES (?, 0, 0)", id);
        if (id == HISTORICAL_TICKET) {
            jdbc.update(
                    """
                            INSERT INTO purchase_request
                                (request_id, session_id, account_id, reservation_version, arrived_at, accepted_at, status, completed_at)
                            VALUES (UUID_TO_BIN(?), ?, 103, 1, ?, ?, 'SUCCEEDED', ?)
                            """,
                    request, id, START.minusSeconds(121).getEpochSecond(), START.minusSeconds(120).getEpochSecond(),
                    START.minusSeconds(115).getEpochSecond());
            jdbc.update(
                    """
                            INSERT INTO ticket_order (id, purchase_request_id, account_id, session_id, source_bucket_no, price_cents,
                                locked_at, payment_window_seconds, payment_deadline, status, ticket_id)
                            VALUES (?, UUID_TO_BIN(?), 103, ?, 0, 500, ?, 600, ?, 'ISSUED', ?)
                            """,
                    id, request, id, START.minusSeconds(115).getEpochSecond(), START.plusSeconds(485).getEpochSecond(),
                    id);
        } else {
            jdbc.update(
                    """
                            INSERT INTO ticket_order (reservation_version,arrived_at,lock_decided_at,id, purchase_request_id, account_id, session_id, source_bucket_no, price_cents,
                                locked_at, payment_window_seconds, payment_deadline, status, ticket_id)
                            VALUES (1,?,?,?, UUID_TO_BIN(?), 103, ?, 0, 500, ?, 600, ?, 'ISSUED', ?)
                            """,
                    START.minusSeconds(121).getEpochSecond(), START.minusSeconds(115).getEpochSecond(), id, request, id,
                    START.minusSeconds(115).getEpochSecond(), START.plusSeconds(485).getEpochSecond(), id);
        }
        String payment = UUID.randomUUID().toString();
        jdbc.update("""
                INSERT INTO ticket_payment(payment_id,order_id,amount_cents,deadline,possibly_sent,current_attempt,
                    transaction_id,received_cents,paid_at,confirmed_at,confirmation_source)
                VALUES(?,?,500,?,TRUE,'A1',?,500,?,?,'RECONCILE')
                """, payment, id, START.plusSeconds(485).getEpochSecond(), UUID.randomUUID().toString(),
                START.minusSeconds(110).getEpochSecond(), START.minusSeconds(105).getEpochSecond());
        jdbc.update(
                "INSERT INTO ticket_payment_attempt(payment_id,attempt_id,status,created_at) VALUES(?,'A1','PAID',?)",
                payment, START.minusSeconds(112).getEpochSecond());
        jdbc.update("""
                INSERT INTO electronic_ticket (id, order_id, account_id, session_id, issued_at)
                VALUES (?, ?, 103, ?, ?)
                """, id, id, id, START.minusSeconds(104).getEpochSecond());
    }

    /**
     * 读独立连接当前看到的验票成功记录数。
     *
     * @param ticketId 需要核验的票
     * @return 已提交的该票验票记录数
     */
    private long rowsFor(long ticketId) {
        return jdbc.queryForObject("SELECT COUNT(*) FROM ticket_checkin WHERE ticket_id = ?", Long.class, ticketId);
    }

    /**
     * 发起 POST 验票。
     *
     * @param ticketId 待验票的票号
     * @param requestNo 由主办方保存的原号
     * @param token 当前测试身份凭据，可为空
     * @return 公开 HTTP 回执
     * @throws Exception 无法执行 HTTP 或解析回执
     */
    private Reply checkIn(long ticketId, String requestNo, String token) throws Exception {
        var body = json.createObjectNode().put("ticketId", ticketId).put("requestNo", requestNo);
        return send("POST", PATH, token, body.toString());
    }

    /**
     * 发起带原号的 GET 验票查询。
     *
     * @param requestNo 主办方保存的原号
     * @param token 当前测试主办方凭据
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
     * 一次主办方 HTTP 结果。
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
         * @param row 此次验票写入
         * @param insert 原 MyBatis Mapper 的写入操作
         * @throws Exception 测试线程未能按时同步
         */
        void write(TicketCheckIn row, Runnable insert) throws Exception;
    }

    /** 用可控时钟和连接代理观测真实的 MySQL 事务及窗口边界。 */
    @TestConfiguration(proxyBeanMethods = false)
    static class Fixtures {

        /** 由 Spring 创建验票验收夹具。 */
        Fixtures() {
        }

        /**
         * 装配使用用例设定时刻的入口时钟。
         *
         * @return 验票 HTTP 的专用测试时钟
         */
        @Bean
        @Primary
        Clock checkinClock() {
            return new Clock() {

                /**
                 * 报告验票测试使用的固定时区。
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
                 * @return 当前验票入口时刻
                 */
                @Override
                public Instant instant() {
                    return NOW.get();
                }
            };
        }

        /**
         * 为真实专用池及验票 Mapper 装配隔离测试探针。
         *
         * @return 只拦截验票数据源及 Mapper 的后处理器
         */
        @Bean
        static BeanPostProcessor checkinFaults() {
            return new BeanPostProcessor() {

                /**
                 * 包装验票连接及插入步骤，普通池用于独立读取事务事实。
                 *
                 * @param bean 刚完成初始化的 Bean
                 * @param beanName Spring 容器中的 Bean 名
                 * @return 验票探针或其他业务的原 Bean
                 */
                @Override
                public Object postProcessAfterInitialization(Object bean, String beanName) {
                    if ("checkinDataSource".equals(beanName) && bean instanceof HikariDataSource pool) {
                        return new TransactionTestDataSource(pool);
                    }
                    if (bean instanceof CheckInMapper mapper) {
                        return Proxy.newProxyInstance(CheckInMapper.class.getClassLoader(),
                                new Class<?>[] { CheckInMapper.class }, (proxy, method, args) -> {
                                    InsertHook hook = INSERT.get();
                                    if (hook != null && method.getName().equals("insert")) {
                                        TicketCheckIn row = (TicketCheckIn) args[0];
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
