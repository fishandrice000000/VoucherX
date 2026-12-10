package com.bethere.session;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.sql.Connection;
import java.sql.DriverManager;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Primary;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.SingleConnectionDataSource;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.ActiveProfiles;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mysql.MySQLContainer;

import com.bethere.BeThereApplication;
import com.bethere.testing.TransactionTestDataSource;
import com.bethere.testing.TransactionTestDataSource.Fault;
import com.zaxxer.hikari.HikariDataSource;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;

/**
 * 以真实 HTTP 和隔离 MySQL 验证第一批的发布契约及事务恢复语义。
 */
@Testcontainers
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
@SpringBootTest(classes = { BeThereApplication.class,
        SessionPublicationIT.Fixtures.class }, webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = {
                "server.address=127.0.0.1",
                "bethere.dev-auth.credentials[0].token=fixture-organizer-1",
                "bethere.dev-auth.credentials[0].role=organizer",
                "bethere.dev-auth.credentials[0].organizer-id=1001",
                "bethere.dev-auth.credentials[1].token=fixture-organizer-2",
                "bethere.dev-auth.credentials[1].role=organizer",
                "bethere.dev-auth.credentials[1].organizer-id=1002",
                "bethere.dev-auth.credentials[2].token=fixture-user",
                "bethere.dev-auth.credentials[2].role=user"
        })
@ActiveProfiles("test")
final class SessionPublicationIT {

    /** 一个只为本套集成测试启动的真实 MySQL 主库，允许本库的账号创建故障触发器。 */
    @Container
    private static final MySQLContainer MYSQL = new MySQLContainer("mysql:8.0")
            .withDatabaseName("bethere_batch1")
            .withCommand("--log-bin-trust-function-creators=1");

    /** 在测试应用的回环地址上发起真实 HTTP POST。 */
    private static final HttpClient HTTP = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(3)).build();

    /** 大多数请求选用第一家主办方的自有凭据。 */
    private static final String ORGANIZER = "fixture-organizer-1";

    /** 一般用例在样例场次开抢前抵达。 */
    private static final Instant BEFORE_PURCHASE_WINDOW = Instant.parse("2027-01-08T00:00:00Z");

    /** HTTP 服务选择的随机端口。 */
    @LocalServerPort
    private int port;

    /** 核对业务数据时从测试库借用的独立连接。 */
    @Autowired
    private JdbcTemplate jdbc;

    /** 发布事务服务，测试以不同默认桶数的控制器重放同一原号。 */
    @Autowired
    private SessionPublicationService publications;

    /** 本应用的迁移执行器，用于验证重复启动的迁移操作。 */
    @Autowired
    private Flyway flyway;

    /** 为真实事务制造阶段明确的单次故障。 */
    @Autowired
    private TransactionTestDataSource dataSource;

    /** 调整 HTTP 入口时刻以验证截止边界。 */
    @Autowired
    private MutableClock clock;

    /** 启动应用使用的 JSON 映射器。 */
    @Autowired
    private JsonMapper json;

    /**
     * 创建测试实例，由 Spring 注入隔离应用与数据库装配。
     */
    SessionPublicationIT() {
    }

    /**
     * 将数据和时钟复位为单个用例拥有的初始条件。
     */
    @BeforeEach
    void resetFixture() {
        dataSource.faultOnNextTransaction(null);
        clock.setInstant(BEFORE_PURCHASE_WINDOW);
        jdbc.update("DELETE FROM inventory_bucket");
        jdbc.update("DELETE FROM ticket_session");
        jdbc.update("DELETE FROM organizer");
        jdbc.update("INSERT INTO organizer (id, name) VALUES (1001, '南门剧院'), (1002, '北门剧院')");
    }

    /**
     * 测试结束后释放 HTTP 客户端资源。
     */
    @AfterAll
    static void closeHttp() {
        HTTP.close();
    }

    /**
     * 核对平台从 V1 建立发布表，重复执行迁移后保留原历史。
     */
    @Test
    void startsWithRepeatableMigration() {
        assertThat(jdbc.queryForList(
                "SELECT table_name FROM information_schema.tables WHERE table_schema = DATABASE()", String.class))
                .contains("organizer", "ticket_session", "inventory_bucket");
        assertThat(flyway.migrate().migrationsExecuted).isZero();
        assertThat(jdbc.queryForObject(
                "SELECT COUNT(*) FROM flyway_schema_history WHERE version = '1' AND success = TRUE", Long.class))
                .isEqualTo(1);
    }

    /**
     * 验证首次发布保存第 1 版和三笔初始库存，丢弃首次回执后仍可按原号取回。
     */
    @Test
    void publishesAndReplaysTheOriginalFact() {
        ObjectNode body = publishBody("P1");

        Reply first = post(ORGANIZER, body);
        Reply replay = post(ORGANIZER, body);
        assertThat(first.status()).isEqualTo(201);
        assertThat(first.body().path("firstPublication").asBoolean()).isTrue();
        assertThat(replay.status()).isEqualTo(200);
        assertThat(replay.body().path("firstPublication").asBoolean()).isFalse();
        assertThat(replay.sessionId()).isEqualTo(first.sessionId());
        for (ObjectNode changed : List.of(body.deepCopy().put("name", "工作日音乐会"),
                body.deepCopy().put("priceCents", 501), body.deepCopy().put("totalQuantity", 11),
                body.deepCopy().put("bucketCount", 2))) {
            assertProblem(post(ORGANIZER, changed), 409, "REQUEST_CONFLICT");
        }
        assertProblem(post(ORGANIZER, changeEndpoint(body, "saleWindow", "start", "2027-01-08T10:00:00+08:00")),
                409, "REQUEST_CONFLICT");
        assertProblem(post(ORGANIZER, changeEndpoint(body, "saleWindow", "end", "2027-01-08T21:00:00+08:00")),
                409, "REQUEST_CONFLICT");
        assertProblem(post(ORGANIZER, changeEndpoint(body, "admissionWindow", "start", "2027-01-09T08:00:00+08:00")),
                409, "REQUEST_CONFLICT");
        assertProblem(post(ORGANIZER, changeEndpoint(body, "admissionWindow", "end", "2027-01-10T00:00:00+08:00")),
                409, "REQUEST_CONFLICT");
        assertThat(jdbc.queryForObject("SELECT reservation_version FROM ticket_session WHERE id = ?", Long.class,
                first.sessionId())).isEqualTo(1);
        assertThat(jdbc.queryForObject("SELECT entry_state FROM ticket_session WHERE id = ?", String.class,
                first.sessionId())).isEqualTo("REBUILDING");
        assertThat(bucketBalances(first.sessionId())).containsExactly(4L, 3L, 3L);
        assertThat(sessionCount()).isEqualTo(1);
    }

    /**
     * 两个独立请求同时提交相同配置，只提交一次首次发布。另一个调用查回相同场次号。
     *
     * @throws Exception 并发请求未能在测试时限内交付结果
     */
    @Test
    void concurrentIdenticalRequestsCommitOnce() throws Exception {
        List<Reply> responses = race(publishBody("P1"), publishBody("P1"));

        assertThat(responses).extracting(Reply::status).containsExactlyInAnyOrder(201, 200);
        assertThat(responses.getFirst().sessionId()).isEqualTo(responses.getLast().sessionId());
        assertThat(sessionCount()).isEqualTo(1);
        assertThat(bucketBalances(responses.getFirst().sessionId())).containsExactly(4L, 3L, 3L);
    }

    /**
     * 两份有效但配置不同的请求竞争同一原号，只写胜者及其全部库存。
     *
     * @throws Exception 并发请求未能在测试时限内交付结果
     */
    @Test
    void concurrentDifferentConfigurationsHaveOneWinner() throws Exception {
        List<Reply> responses = race(publishBody("P1"), publishBody("P1").put("totalQuantity", 11));

        assertThat(responses).extracting(Reply::status).containsExactlyInAnyOrder(201, 409);
        Reply winner = responses.stream().filter(reply -> reply.status() == 201).findFirst().orElseThrow();
        Reply loser = responses.stream().filter(reply -> reply.status() == 409).findFirst().orElseThrow();
        assertProblem(loser, 409, "REQUEST_CONFLICT");
        assertThat(sessionCount()).isEqualTo(1);
        Long total = jdbc.queryForObject("SELECT total_quantity FROM ticket_session WHERE id = ?", Long.class,
                winner.sessionId());
        assertThat(total).isIn(10L, 11L);
        assertThat(bucketBalances(winner.sessionId()).stream().mapToLong(Long::longValue).sum()).isEqualTo(total);
    }

    /**
     * 第一个分块已写入后，下一分块里的真实主键冲突应回滚场次和前一分块。
     */
    @Test
    void rollsBackSessionAndEarlierBucketBatch() {
        ObjectNode body = publishBody("P1").put("totalQuantity", 258).put("bucketCount", 130);
        jdbc.execute("""
                CREATE TRIGGER publication_test_bucket_collision
                BEFORE INSERT ON inventory_bucket FOR EACH ROW
                SET NEW.bucket_no = IF(NEW.bucket_no = 64, 0, NEW.bucket_no)
                """);
        try {
            assertProblem(post(ORGANIZER, body), 500, "INTERNAL_ERROR");
            assertNoPublication();
        } finally {
            jdbc.execute("DROP TRIGGER publication_test_bucket_collision");
        }

        Reply retry = post(ORGANIZER, body);
        assertThat(retry.status()).isEqualTo(201);
        assertThat(bucketBalances(retry.sessionId())).hasSize(130);
        assertThat(bucketBalances(retry.sessionId()).stream().mapToLong(Long::longValue).sum()).isEqualTo(258);
        assertThat(sessionCount()).isEqualTo(1);
    }

    /**
     * 写入第二组桶时断开 MySQL 会话，核对整笔未提交以及原号可以重提。
     *
     * @throws Exception 隔离数据库连接不可用，或未在时限内取得 HTTP 答复
     */
    @Test
    void returnsUnavailableWhenBucketWriteLosesConnection() throws Exception {
        ObjectNode body = publishBody("P1").put("totalQuantity", 130).put("bucketCount", 130);
        jdbc.execute("""
                CREATE TRIGGER publication_test_bucket_disconnect
                BEFORE INSERT ON inventory_bucket FOR EACH ROW
                BEGIN
                    IF NEW.bucket_no = 64 THEN
                        DO GET_LOCK('publication_test_bucket_writer', 0);
                        DO GET_LOCK('publication_test_bucket_gate', 15);
                        DO RELEASE_LOCK('publication_test_bucket_gate');
                        DO RELEASE_LOCK('publication_test_bucket_writer');
                    END IF;
                END
                """);
        try (ExecutorService requests = Executors.newVirtualThreadPerTaskExecutor();
                Connection observer = DriverManager.getConnection(MYSQL.getJdbcUrl(), MYSQL.getUsername(),
                        MYSQL.getPassword())) {
            JdbcTemplate observerJdbc = new JdbcTemplate(new SingleConnectionDataSource(observer, true));
            assertThat(observerJdbc.queryForObject("SELECT GET_LOCK('publication_test_bucket_gate', 0)", Integer.class))
                    .isEqualTo(1);

            // 只有处理 64 号桶的写会话才会持有标记锁，观察连接关闭前它无法越过下一把锁。
            Future<Reply> pending = requests.submit(() -> post(ORGANIZER, body));
            long writerId = await().alias("MySQL 写会话到达 64 号桶").atMost(Duration.ofSeconds(7))
                    .until(() -> observerJdbc.queryForObject("SELECT IS_USED_LOCK('publication_test_bucket_writer')",
                            Long.class), Objects::nonNull);
            observerJdbc.execute("KILL CONNECTION " + writerId);

            assertProblem(pending.get(10, TimeUnit.SECONDS), 503, "TEMPORARILY_UNAVAILABLE");
            assertNoPublication();
        } finally {
            jdbc.execute("DROP TRIGGER publication_test_bucket_disconnect");
        }

        Reply retry = post(ORGANIZER, body);
        assertThat(retry.status()).isEqualTo(201);
        List<Long> balances = bucketBalances(retry.sessionId());
        assertThat(balances).hasSize(130);
        assertThat(balances.stream().mapToLong(Long::longValue).sum()).isEqualTo(130);
        assertThat(sessionCount()).isEqualTo(1);
    }

    /**
     * 数据库真实提交后丢失确认，应用回复待确认，重提原号按已提交事实返回 200。
     */
    @Test
    void replaysCommittedRequestAfterLostCommitAcknowledgement() {
        ObjectNode body = publishBody("P1");
        dataSource.faultOnNextTransaction(Fault.COMMITTED_WITHOUT_ACK);

        assertProblem(post(ORGANIZER, body), 503, "OUTCOME_UNKNOWN");
        assertThat(sessionCount()).isEqualTo(1);
        Long committedSession = jdbc.queryForObject("SELECT id FROM ticket_session", Long.class);
        assertThat(bucketBalances(committedSession)).containsExactly(4L, 3L, 3L);

        Reply retry = post(ORGANIZER, body);
        assertThat(retry.status()).isEqualTo(200);
        assertThat(retry.sessionId()).isEqualTo(committedSession);
        assertThat(sessionCount()).isEqualTo(1);
    }

    /**
     * 数据库真实回滚且应用收到相同的通信异常。此前无业务事实，重提原号可首次发布。
     */
    @Test
    void createsOnRetryWhenUnknownTransactionRolledBack() {
        ObjectNode body = publishBody("P1");
        dataSource.faultOnNextTransaction(Fault.ROLLED_BACK_WITHOUT_ACK);

        assertProblem(post(ORGANIZER, body), 503, "OUTCOME_UNKNOWN");
        assertNoPublication();

        Reply retry = post(ORGANIZER, body);
        assertThat(retry.status()).isEqualTo(201);
        assertThat(bucketBalances(retry.sessionId())).containsExactly(4L, 3L, 3L);
        assertThat(sessionCount()).isEqualTo(1);
    }

    /**
     * 借连接失败时应用可以确认尚未提交。原号重提可以正常首次创建。
     */
    @Test
    void distinguishesUnavailableBeforePublishing() {
        ObjectNode body = publishBody("P1");
        dataSource.faultOnNextTransaction(Fault.BORROW_UNAVAILABLE);

        assertProblem(post(ORGANIZER, body), 503, "TEMPORARILY_UNAVAILABLE");
        assertNoPublication();
        assertThat(post(ORGANIZER, body).status()).isEqualTo(201);
    }

    /**
     * 身份区分 401 和 403，并由服务端绑定主办方。不同主办方、原号和大小写保留各自业务键。
     */
    @Test
    void isolatesOrganizerScopesAndRequiresCredentials() {
        ObjectNode body = publishBody("P1");
        assertProblem(post(null, body), 401, "UNAUTHENTICATED");
        assertProblem(post("wrong-fixture-token", body), 401, "UNAUTHENTICATED");
        assertProblem(post("fixture-user", body), 403, "FORBIDDEN");
        assertNoPublication();

        body.put("organizerId", 1002);
        Reply first = post(ORGANIZER, body);
        Reply otherOrganizer = post("fixture-organizer-2", publishBody("P1"));
        Reply otherNumber = post(ORGANIZER, publishBody("P2"));
        Reply lowerCase = post(ORGANIZER, publishBody("p1"));
        assertThat(List.of(first, otherOrganizer, otherNumber, lowerCase)).extracting(Reply::status)
                .containsOnly(201);
        assertThat(List.of(first, otherOrganizer, otherNumber, lowerCase)).extracting(Reply::sessionId)
                .doesNotHaveDuplicates();
        assertThat(jdbc.queryForObject("SELECT organizer_id FROM ticket_session WHERE id = ?", Long.class,
                first.sessionId())).isEqualTo(1001);
        assertThat(sessionCount()).isEqualTo(4);
    }

    /**
     * 区分缺字段、超长发布号和可解析的非法配置，并核对 UTF-8 字节及 Unicode 码点的边界。
     */
    @Test
    void enforcesStructuralAndBusinessLimits() {
        ObjectNode missing = publishBody("P1");
        missing.remove("priceCents");
        assertProblem(post(ORGANIZER, missing), 400, "INVALID_REQUEST");
        assertProblem(post(ORGANIZER, publishBody(" ")), 400, "INVALID_REQUEST");
        String exactRequestNo = "🍵".repeat(32);
        assertProblem(post(ORGANIZER, publishBody(exactRequestNo + "A")), 400, "INVALID_REQUEST");
        assertProblem(post(ORGANIZER, publishBody("P1").put("name", "🍵".repeat(129))), 422, "INVALID_CONFIGURATION");
        assertProblem(post(ORGANIZER, publishBody("P1").put("totalQuantity", 300).put("bucketCount", 257)), 422,
                "INVALID_CONFIGURATION");
        assertProblem(post(ORGANIZER, publishBody("P1").put("bucketCount", 11)), 422, "INVALID_CONFIGURATION");
        assertProblem(post(ORGANIZER, publishBody("P1").put("bucketCount", 0)), 422, "INVALID_CONFIGURATION");
        assertProblem(post(ORGANIZER, publishBody("P1").put("priceCents", 0)), 422, "INVALID_CONFIGURATION");
        ObjectNode invalidWindow = publishBody("P1");
        ((ObjectNode) invalidWindow.get("saleWindow")).put("end", "2027-01-08T09:00:00+08:00");
        assertProblem(post(ORGANIZER, invalidWindow), 422, "INVALID_CONFIGURATION");
        ((ObjectNode) invalidWindow.get("saleWindow")).put("end", "2027-01-08T22:00:00");
        assertProblem(post(ORGANIZER, invalidWindow), 400, "INVALID_REQUEST");
        ObjectNode overlappingWindows = changeEndpoint(publishBody("P2"), "admissionWindow", "start",
                "2027-01-08T08:00:00+08:00");
        assertProblem(post(ORGANIZER, changeEndpoint(overlappingWindows, "admissionWindow", "end",
                "2027-01-08T21:59:59.999999999+08:00")), 422, "INVALID_CONFIGURATION");
        assertNoPublication();
        assertThat(post(ORGANIZER, changeEndpoint(overlappingWindows, "admissionWindow", "end",
                "2027-01-08T22:00:00+08:00")).status()).isEqualTo(201);

        ObjectNode atLimits = publishBody(exactRequestNo).put("name", "🍵".repeat(128))
                .put("totalQuantity", 257).put("bucketCount", 256);
        Reply created = post(ORGANIZER, atLimits);
        assertThat(created.status()).isEqualTo(201);
        assertThat(bucketBalances(created.sessionId())).hasSize(256);
        assertThat(post(ORGANIZER, atLimits).sessionId()).isEqualTo(created.sessionId());
    }

    /**
     * 省略、null 和与实际桶数一致的显式值重放等价。同一 UTC 时刻的不同偏移等价，纳秒差异保留。
     */
    @Test
    void normalizesDefaultsAndPreservesNanoseconds() {
        ObjectNode initial = publishBody("P1");
        initial.remove("bucketCount");
        ((ObjectNode) initial.get("saleWindow")).put("start", "2027-01-08T09:00:00.000000001+08:00");
        Reply created = post(ORGANIZER, initial);
        assertThat(created.status()).isEqualTo(201);

        ObjectNode equivalent = initial.deepCopy();
        ((ObjectNode) equivalent.get("saleWindow")).put("start", "2027-01-08T01:00:00.000000001Z");
        equivalent.putNull("bucketCount");
        assertThat(post(ORGANIZER, equivalent).status()).isEqualTo(200);
        assertProblem(post(ORGANIZER, equivalent.deepCopy().put("bucketCount", 1)), 409, "REQUEST_CONFLICT");
        equivalent.put("bucketCount", 10);
        assertThat(post(ORGANIZER, equivalent).sessionId()).isEqualTo(created.sessionId());
        ((ObjectNode) equivalent.get("saleWindow")).put("start", "2027-01-08T01:00:00.000000002Z");
        assertProblem(post(ORGANIZER, equivalent), 409, "REQUEST_CONFLICT");
        assertThat(bucketBalances(created.sessionId())).hasSize(10).containsOnly(1L);
    }

    /**
     * 使用同一个已提交场次，分别以新的默认桶数和显式改桶请求重放。
     */
    @Test
    void replaysOriginalDefaultAfterReconfiguration() {
        ObjectNode body = publishBody("P-default").put("totalQuantity", 200);
        body.remove("bucketCount");
        Reply first = post(ORGANIZER, body);
        assertThat(first.status()).isEqualTo(201);
        assertThat(bucketBalances(first.sessionId())).hasSize(128);
        var input = json.treeToValue(body, SessionController.PublishRequest.class);
        var reconfigured = new SessionPublicationController(publications, new PublicationInventorySettings(64, 256));
        var replay = reconfigured.publish(1001, BEFORE_PURCHASE_WINDOW, input);
        assertThat(replay.getStatusCode().value()).isEqualTo(200);
        assertThat(replay.getBody().sessionId()).isEqualTo(first.sessionId());
        assertProblem(post(ORGANIZER, body.deepCopy().put("bucketCount", 64)), 409, "REQUEST_CONFLICT");
    }

    /**
     * 在开售后及截止前一纳秒仍可发布。正好到截止时，只允许按已提交原号核实。
     */
    @Test
    void cutoffAppliesOnlyToFirstPublication() {
        ObjectNode body = publishBody("P1");
        clock.setInstant(Instant.parse("2027-01-08T13:59:59.999999999Z"));
        Reply created = post(ORGANIZER, body);
        assertThat(created.status()).isEqualTo(201);

        clock.setInstant(Instant.parse("2027-01-08T14:00:00Z"));
        Reply replay = post(ORGANIZER, body);
        assertThat(replay.status()).isEqualTo(200);
        assertThat(replay.sessionId()).isEqualTo(created.sessionId());
        assertProblem(post(ORGANIZER, body.deepCopy().put("name", "另一份有效配置")), 409, "REQUEST_CONFLICT");
        assertProblem(post(ORGANIZER, publishBody("P2")), 422, "INVALID_CONFIGURATION");
        assertThat(sessionCount()).isEqualTo(1);
        assertThat(bucketBalances(created.sessionId())).containsExactly(4L, 3L, 3L);
    }

    /**
     * 创建符合场次正常用例的 JSON 对象。
     *
     * @param requestNo 要提交的主办方原发布号
     * @return 可供当前用例调整的独立发布正文
     */
    private ObjectNode publishBody(String requestNo) {
        ObjectNode body = (ObjectNode) json.readTree("""
                {
                  "name": "周末音乐会",
                  "priceCents": 500,
                  "totalQuantity": 10,
                  "bucketCount": 3,
                  "saleWindow": {"start": "2027-01-08T09:00:00+08:00", "end": "2027-01-08T22:00:00+08:00"},
                  "admissionWindow": {"start": "2027-01-09T00:00:00+08:00", "end": "2027-01-11T00:00:00+08:00"}
                }
                """);
        return body.put("publishRequestNo", requestNo);
    }

    /**
     * 从独立副本替换一个时间端点，供重放与边界校验共用原发布正文。
     *
     * @param body 原发布正文
     * @param window 要修改的售票或入场窗口
     * @param endpoint 要替换的开始或结束端点
     * @param value 新的端点字符串
     * @return 只有目标端点不同的发布正文
     */
    private ObjectNode changeEndpoint(ObjectNode body, String window, String endpoint, String value) {
        ObjectNode changed = body.deepCopy();
        ((ObjectNode) changed.get(window)).put(endpoint, value);
        return changed;
    }

    /**
     * 通过回环地址调用真实发布入口并解析响应。
     *
     * @param token 本次使用的开发凭据，空值表示不提供身份
     * @param body 发布接口 JSON 正文
     * @return 应用实际回复的状态和正文
     */
    private Reply post(String token, ObjectNode body) {
        HttpRequest.Builder request = HttpRequest.newBuilder(
                URI.create("http://127.0.0.1:" + port + "/api/organizer/sessions"))
                .timeout(Duration.ofSeconds(10))
                .header("Content-Type", "application/json");
        if (token != null) {
            request.header("Authorization", "Bearer " + token);
        }
        HttpResponse<String> response = HTTP.sendAsync(
                request.POST(HttpRequest.BodyPublishers.ofByteArray(json.writeValueAsBytes(body))).build(),
                HttpResponse.BodyHandlers.ofString()).join();
        return new Reply(response.statusCode(), json.readTree(response.body()));
    }

    /**
     * 放行两个独立请求同时竞争，再等两个结果都返回。
     *
     * @param first 第一份发布正文
     * @param second 第二份发布正文
     * @return 两个请求的结果，按发起任务的顺序排列
     * @throws Exception 请求未能在测试时限内交付结果
     */
    private List<Reply> race(ObjectNode first, ObjectNode second) throws Exception {
        CyclicBarrier start = new CyclicBarrier(2);
        try (ExecutorService requests = Executors.newVirtualThreadPerTaskExecutor()) {
            Future<Reply> left = requests.submit(() -> {
                start.await(3, TimeUnit.SECONDS);
                return post(ORGANIZER, first);
            });
            Future<Reply> right = requests.submit(() -> {
                start.await(3, TimeUnit.SECONDS);
                return post(ORGANIZER, second);
            });
            return List.of(left.get(12, TimeUnit.SECONDS), right.get(12, TimeUnit.SECONDS));
        }
    }

    /**
     * 核对客户端拿到约定的状态和错误码。
     *
     * @param reply HTTP 调用的实际答复
     * @param status 期望首行状态码
     * @param code 期望 JSON 业务码
     */
    private void assertProblem(Reply reply, int status, String code) {
        assertThat(reply.status()).as(reply.body().toString()).isEqualTo(status);
        assertThat(reply.body().path("code").asString()).isEqualTo(code);
    }

    /**
     * 从独立连接核对场次与桶均未留下已提交记录。
     */
    private void assertNoPublication() {
        assertThat(sessionCount()).isZero();
        assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM inventory_bucket", Long.class)).isZero();
    }

    /**
     * 统计隔离数据库里的已提交场次。
     *
     * @return 场次行数
     */
    private long sessionCount() {
        return jdbc.queryForObject("SELECT COUNT(*) FROM ticket_session", Long.class);
    }

    /**
     * 按零起桶号查询一场场次的实际余额。
     *
     * @param sessionId 已提交场次的主键
     * @return 该场次各桶按桶号排列的余额
     */
    private List<Long> bucketBalances(long sessionId) {
        return jdbc.queryForList(
                "SELECT remaining_quantity FROM inventory_bucket WHERE session_id = ? ORDER BY bucket_no", Long.class,
                sessionId);
    }

    /**
     * 测试从实际 HTTP 连接收到的发布答复。
     *
     * @param status 首行状态码
     * @param body 应用写出的 JSON 正文
     */
    private record Reply(int status, JsonNode body) {

        /**
         * 获取已提交的发布编号。
         *
         * @return 成功正文里的场次 ID
         */
        private long sessionId() {
            assertThat(body.path("sessionId").isIntegralNumber()).isTrue();
            return body.path("sessionId").longValue();
        }
    }

    /**
     * 将测试数据源和可调时钟注入真实 Spring 应用。
     */
    @TestConfiguration(proxyBeanMethods = false)
    static class Fixtures {

        /**
         * 由 Spring 加载隔离测试所需的两个替代配置。
         */
        Fixtures() {
        }

        /**
         * 建立只连接当前 MySQL 容器的真实连接池，再包装测试故障。
         *
         * @return 测试使用的数据源
         */
        @Bean
        TransactionTestDataSource testDataSource() {
            HikariDataSource pool = new HikariDataSource();
            pool.setJdbcUrl(MYSQL.getJdbcUrl());
            pool.setUsername(MYSQL.getUsername());
            pool.setPassword(MYSQL.getPassword());
            return new TransactionTestDataSource(pool);
        }

        /**
         * 提供供 HTTP 入口读取的可调时钟。
         *
         * @return 初始停在领取开始前的 UTC 时钟
         */
        @Bean
        @Primary
        MutableClock testClock() {
            return new MutableClock(new AtomicReference<>(BEFORE_PURCHASE_WINDOW), ZoneOffset.UTC);
        }
    }

    /**
     * 可跨 HTTP 处理线程观察同一可调时刻的测试时钟。
     */
    private static final class MutableClock extends Clock {

        /** 该时钟的各时区视图共享的可观察时刻。 */
        private final AtomicReference<Instant> time;

        /** 当前视图声明的时区。 */
        private final ZoneId zone;

        /**
         * 创建共享同一个时刻的时钟视图。
         *
         * @param time 当前时刻的共享引用
         * @param zone 时钟视图的时区
         */
        private MutableClock(AtomicReference<Instant> time, ZoneId zone) {
            this.time = time;
            this.zone = zone;
        }

        /**
         * 设置下一次请求可读到的应用时刻。
         *
         * @param value 下一次读取应返回的时刻
         */
        private void setInstant(Instant value) {
            time.set(value);
        }

        /**
         * 返回当前视图的时区。
         *
         * @return 时钟的时区
         */
        @Override
        public ZoneId getZone() {
            return zone;
        }

        /**
         * 以新时区读取相同的测试时刻。
         *
         * @param zone 新视图的时区
         * @return 保持同一时间来源的时钟
         */
        @Override
        public Clock withZone(ZoneId zone) {
            return new MutableClock(time, zone);
        }

        /**
         * 读取当前用例设置的时刻。
         *
         * @return HTTP 入口应记录的到达时刻
         */
        @Override
        public Instant instant() {
            return time.get();
        }
    }
}
