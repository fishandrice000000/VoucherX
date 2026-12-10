package com.bethere.purchase;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.verify;

import java.math.BigDecimal;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.context.annotation.Bean;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.Network;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mysql.MySQLContainer;

import com.bethere.BeThereApplication;
import com.bethere.session.SessionEntryRecoveryJob;
import com.bethere.session.SessionEntryService;
import com.bethere.session.SessionVersion;
import com.bethere.session.TicketSessionMapper;
import com.bethere.session.TimeWindow;
import com.bethere.admission.PurchaseRateControlJob;
import com.bethere.common.ResultUnavailableException;
import com.bethere.order.lock.OrderLockConsumer;
import com.bethere.order.lock.OrderLockConsumer.Acknowledgement;
import com.bethere.order.lock.OrderLockMessage;
import com.bethere.order.lock.OrderLockProducer;
import com.bethere.order.lock.OrderLockService;
import com.bethere.reservation.PurchaseEntryIndex;
import com.bethere.reservation.PurchaseReservation;
import com.bethere.reservation.PurchaseReservationResult;
import com.bethere.reservation.RedisReservationStore;
import com.bethere.reservation.RedisReservationVersionStore;
import com.bethere.reservation.ReservationInspectionJob;

import io.micrometer.core.instrument.MeterRegistry;
import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

/** 用真实 HTTP、MySQL、Redis 和 RocketMQ 验证购票链路与故障边界。 */
@Testcontainers
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
@SpringBootTest(classes = { BeThereApplication.class,
        PurchaseDeliveryIT.Fixtures.class }, webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = {
                "spring.profiles.active=test",
                "bethere.background.mode=shared",
                "bethere.dev-auth.credentials[0].token=organizer-fixture",
                "bethere.dev-auth.credentials[0].role=ORGANIZER",
                "bethere.dev-auth.credentials[0].organizer-id=900",
                "bethere.dev-auth.credentials[1].token=user-fixture",
                "bethere.dev-auth.credentials[1].role=USER",
                "bethere.dev-auth.credentials[1].user-id=901",
                "bethere.dev-auth.credentials[2].token=other-fixture",
                "bethere.dev-auth.credentials[2].role=USER",
                "bethere.dev-auth.credentials[2].user-id=902",
                "bethere.recovery.lock-order.first-check-delay=2s",
                "bethere.recovery.lock-order.scan-delay=200ms",
                "bethere.recovery.lock-order.retry-interval=2s",
                "bethere.mq.send-timeout=3s",
                "bethere.purchase.delivery.max-redeliveries=1",
                "bethere.purchase.entry-scan-delay=1h",
                "bethere.purchase.inspection-scan-delay=1h",
                "bethere.purchase.zero-quota-sustained=100ms",
                "bethere.admission.sample-delay=250ms",
                "bethere.purchase.filter-rebuild.request-page-size=32",
                "bethere.purchase.filter-rebuild.binding-page-size=1",
                "bethere.purchase.filter-rebuild.active-scan-count=7",
                "bethere.purchase.filter-rebuild.wait-timeout=3s",
                "bethere.purchase.filter-rebuild.retry-interval=25ms",
                "bethere.purchase.filter-rebuild.lease-duration=30s",
                "bethere.admission.token-capacity=64",
                "bethere.admission.mode=fixed", "bethere.admission.fixed-rate=1"
        })
final class PurchaseDeliveryIT {
    /** 真实受理与锁票事务的数据源。 */
    @Container
    private static final MySQLContainer MYSQL = new MySQLContainer("mysql:8.0");
    /** 测试手动保存快照，用于稳定复现 Redis 会话更换与旧数据回退。 */
    @Container
    private static final GenericContainer<?> REDIS = new GenericContainer<>("redis:7.4-alpine")
            .withExposedPorts(6379)
            .withCommand("sh", "-ec", "while :; do redis-server --save '' --appendonly no; sleep 0.1; done");
    /** 测试 NameServer 与 Broker 共用的网络。 */
    private static final Network MQ_NETWORK = Network.newNetwork();
    /** 提供实际的 RocketMQ 路由。 */
    @Container
    private static final GenericContainer<?> NAMESERVER = new GenericContainer<>("apache/rocketmq:5.3.4")
            .withNetwork(MQ_NETWORK).withNetworkAliases("namesrv").withExposedPorts(9876)
            .withEnv("HEAP_OPTS", "-Xms128m -Xmx128m -Xmn32m").withCommand("sh", "mqnamesrv");
    /** 在隔离网络中处理实际锁票发送、交付和 ACK。 */
    @Container
    private static final GenericContainer<?> BROKER = new GenericContainer<>("apache/rocketmq:5.3.4")
            .withNetwork(MQ_NETWORK).dependsOn(NAMESERVER).withExposedPorts(10911)
            .withEnv("NAMESRV_ADDR", "namesrv:9876").withEnv("HEAP_OPTS", "-Xms256m -Xmx256m -Xmn64m")
            .withCopyToContainer(org.testcontainers.images.builder.Transferable.of(
                    "namesrvAddr=namesrv:9876\nflushDiskType="
                            + ("broker".equals(System.getProperty("bethere.purchase.handoff"))
                                    ? "SYNC_FLUSH"
                                    : "ASYNC_FLUSH")
                            + "\n"),
                    "/tmp/bt-broker.conf")
            .withCommand("sh", "mqbroker", "-c", "/tmp/bt-broker.conf").waitingFor(Wait.forListeningPort());
    /** 测试的实际服务监听端口。 */
    @LocalServerPort
    private int port;
    /** 独立于服务事务查询事实或创建故障夹具。 */
    @Autowired
    private JdbcTemplate jdbc;
    /** 创建单笔已确认关闭的夹具，使用平台共用的原桶返还事务。 */
    @Autowired
    private com.bethere.order.OrderInventoryReturn returns;
    /** 让返桶与关闭在同一个数据库事务完成。 */
    @Autowired
    private org.springframework.transaction.support.TransactionTemplate writes;

    /** 劫持指定原号的首投，其他号走真实发送方。 */
    @MockitoSpyBean
    private OrderLockProducer producer;
    /** 观察正常 Redis 调用，并只在指定号的边界注入确认丢失。 */
    @MockitoSpyBean
    private RedisReservationStore reservations;
    /** 与入口共用的全局原号过滤器和路由。 */
    @Autowired
    private PurchaseEntryIndex index;
    /** 劫持指定版的暂停动作来验证 ACK 后的持久接续。 */
    @Autowired
    private RedisReservationVersionStore versions;
    /** 由用例显式控制扫描时点，在恢复用例中另启应用验证后台扫描。 */
    @Autowired
    private SessionEntryRecoveryJob recovery;
    /** 主库条件写和 Redis 售罄暂停由生产服务执行。 */
    @Autowired
    private SessionEntryService entries;
    /** 测试自行决定到期巡检时刻。 */
    @Autowired
    private ReservationInspectionJob inspection;
    /** 独立读取主库准备授权并直接检验绑定条件。 */
    @Autowired
    private TicketSessionMapper sessionRows;
    /** 在真实 MySQL 更新之后模拟丢失应用可见的回执。 */
    @Autowired
    private PurchaseSqlProbe sqlProbe;
    /** 读取入口实际使用的最近完整积压样本。 */
    @Autowired
    private PurchaseRateControlJob admission;
    /** 查看应用确认的耗尽与恢复事件。 */
    @Autowired
    private MeterRegistry meters;
    /** 核对两次主库点查均未命中。 */
    @Autowired
    private PurchaseQueryService queries;
    /** 在原号重试和巡检入队前设置并发屏障，实际受理仍交给主库。 */
    @MockitoSpyBean
    private PurchaseRegistrationService registration;
    /** 决定并发屏障设在逐笔 INSERT 前还是合批队列前。 */
    @Autowired
    private RegistrationSettings registrationSettings;
    /** 核验终态及准备纯主库的售罄差异。 */
    @Autowired
    private OrderLockService locks;
    /** 从真实 Broker 交付观察消费者交回的确认。 */
    @MockitoSpyBean
    private OrderLockConsumer consumer;
    /** 测试使用的 HTTP 客户端。 */
    private final HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(3)).build();
    /** 用树模型提取黑盒回执。 */
    private final ObjectMapper json = new ObjectMapper();

    /** 由 Spring 构建测试实例。 */
    PurchaseDeliveryIT() {
    }

    /**
     * 把动态测试端口交给真实应用。
     * @param properties Spring 动态配置注册表
     */
    @DynamicPropertySource
    static void configure(DynamicPropertyRegistry properties) {
        String signingKey = UUID.randomUUID().toString();
        properties.add("bethere.purchase.receipt-secret", () -> signingKey);
        properties.add("spring.datasource.url", MYSQL::getJdbcUrl);
        properties.add("spring.datasource.username", MYSQL::getUsername);
        properties.add("spring.datasource.password", MYSQL::getPassword);
        properties.add("bethere.purchase.redis.uri",
                () -> "redis://" + REDIS.getHost() + ":" + REDIS.getMappedPort(6379));
        properties.add("bethere.purchase.delivery.nameserver",
                () -> NAMESERVER.getHost() + ":" + NAMESERVER.getMappedPort(9876));
    }

    /**
     * 显式创建测试主题和消费组，并预置开发凭据对应的已有账号。
     * @param jdbc 主库访问工具
     * @throws Exception 容器命令执行失败
     */
    @BeforeAll
    static void provision(@Autowired JdbcTemplate jdbc) throws Exception {
        mqAdmin("updateTopic", "-n", "namesrv:9876", "-b", "127.0.0.1:10911", "-t", "BeThere_TicketWork");
        mqAdmin("updateSubGroup", "-n", "namesrv:9876", "-b", "127.0.0.1:10911", "-g", "bethere-lock-consumer");
        jdbc.update("INSERT INTO organizer(id,name) VALUES (900,'测试主办方')");
        jdbc.update("INSERT INTO audience_account(id,nickname) VALUES (901,'小李'),(902,'小周')");
    }

    /**
     * 卡住真实 Broker 回调直到 HTTP 202 返回，检验无主库行时的本人查询与带凭证恢复。
     * @throws Exception 真实依赖启动、执行或等待失败
     */
    @Test
    @org.junit.jupiter.api.condition.EnabledIfSystemProperty(named = "bethere.purchase.handoff", matches = "broker")
    void confirmsBrokerBeforeRegistrationAndFencesLateCacheFill() throws Exception {
        long session = publish(1);
        UUID id = UUID.randomUUID();
        String server = versions.serverId();
        var hold = new PurchaseReservation(session, 1, 901, id);
        String mark = "bethere:session:" + session + ":1:mq-confirmed";
        String cache = "bethere:pending:" + server + ":" + id;
        assertThat(index.lookup(session, id).maybe()).isFalse();
        await().atMost(Duration.ofSeconds(10)).until(() -> admission.latestSnapshot()
                .filter(sample -> !sample.paused() && Instant.now().isBefore(sample.validUntil())).isPresent());
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        doAnswer(call -> {
            entered.countDown();
            if (!release.await(25, TimeUnit.SECONDS)) {
                throw new IllegalStateException("测试未放开原号登记");
            }
            return call.callRealMethod();
        }).when(registration).accept(any(), eq(hold), eq(server));
        String path = "/api/purchase-requests/" + id;
        try {
            var post = submit(session, id, "user-fixture", false);
            assertThat(post.status()).as(post.body().toString()).isEqualTo(202);
            assertThat(post.receipt()).isNotEmpty();
            // 首次路由发现可能晚于快照过期，缓存的起点是同步发送确认。
            assertThat(redis("GET", cache)).isEqualTo("P:901:" + session);
            assertThat(redis("HGET", mark, id.toString())).isNotEmpty();
            assertThat(index.holdCount()).isPositive();
            assertThat(queries.findForUser(901, id)).isEmpty();
            assertThat(request("GET", path, "user-fixture", "").body().path("status").asString()).isEqualTo("PENDING");
            redis("DEL", cache);
            assertThat(request("GET", path, "user-fixture", "").status()).isEqualTo(200);
            redis("HDEL", mark, id.toString());
            assertThat(request("GET", path, "user-fixture", "", post.receipt()).status()).isEqualTo(200);
            assertThat(request("GET", path, "other-fixture", "", post.receipt()).status()).isEqualTo(404);
            assertThat(request("GET", path, "user-fixture", "", post.receipt() + "x").status()).isEqualTo(503);
            index.confirmBroker(hold, server);
            assertThat(entered.await(35, TimeUnit.SECONDS)).isTrue();
            assertThat(queries.findForUser(901, id)).isEmpty();
        } finally {
            release.countDown();
        }
        long order = awaitOrder(id);
        await().atMost(Duration.ofSeconds(8)).until(() -> redis("HEXISTS", mark, id.toString()).equals("0"));
        index.confirmBroker(hold, server);
        assertThat(redis("EXISTS", cache)).isEqualTo("0");
        assertThat(submit(session, id, "user-fixture", false).body().path("order").path("id").longValue())
                .isEqualTo(order);
        verify(producer, org.mockito.Mockito.never()).enqueueFirst(new OrderLockMessage(id));
        var encoded = org.mockito.ArgumentCaptor.forClass(String.class);
        verify(producer).sendApplication(eq(new OrderLockMessage(id)), encoded.capture());
        assertThat(producer.sendApplication(new OrderLockMessage(id), encoded.getValue()))
                .isEqualTo(OrderLockProducer.SendResult.CONFIRMED);
        verify(registration, org.mockito.Mockito.timeout(15000).atLeast(2)).accept(any(), eq(hold), eq(server));
        assertThat(awaitOrder(id)).isEqualTo(order);
    }

    /**
     * 在已答复的消息登记前撤销场次基线，重建过滤器不得放行第二次预占或阻止原消息落库。
     * @throws Exception 真实依赖执行失败或未观察到订单
     */
    @Test
    @org.junit.jupiter.api.condition.EnabledIfSystemProperty(named = "bethere.purchase.handoff", matches = "broker")
    void registersSignedApplicationAfterContinuityLoss() throws Exception {
        long session = publish(1);
        var version = new SessionVersion(session, 1);
        UUID id = UUID.randomUUID();
        String server = versions.serverId();
        var hold = new PurchaseReservation(session, 1, 901, id);
        var release = new CountDownLatch(1);
        doAnswer(call -> {
            if (!release.await(25, TimeUnit.SECONDS)) {
                throw new IllegalStateException("测试未放开撤销基线后的登记");
            }
            return call.callRealMethod();
        }).when(registration).accept(any(), eq(hold), eq(server));
        index.lookup(session, id);
        await().atMost(Duration.ofSeconds(10)).until(() -> admission.latestSnapshot()
                .filter(sample -> !sample.paused() && Instant.now().isBefore(sample.validUntil())).isPresent());
        String ready = "bethere:purchase-filter:ready";
        String path = "/api/purchase-requests/" + id;
        try {
            var post = submit(session, id, "user-fixture", false);
            assertThat(post.status()).isEqualTo(202);
            entries.invalidateContinuity(version);
            recovery.recover(version);
            assertThat(entryState(session)).isEqualTo("PAUSED_FOR_INSPECTION");
            redis("DEL", ready);
            assertThat(request("GET", path, "user-fixture", "", post.receipt()).status()).isEqualTo(200);
            assertThat(redis("GET", ready)).isEqualTo("recovering:" + server);
            assertThat(submit(session, UUID.randomUUID(), "other-fixture", false).status()).isEqualTo(503);
            assertThat(queries.findForUser(901, id)).isEmpty();
            release.countDown();
            long order = awaitOrder(id);
            assertThat(request("GET", path, "user-fixture", "").body().path("order").path("id").longValue())
                    .isEqualTo(order);
        } finally {
            release.countDown();
            // 仅撤销本用例对共享测试容器施加的故障，留给后续用例正常的原号索引。
            jdbc.update("UPDATE ticket_session SET redis_server_id=? WHERE id=? AND redis_server_id IS NULL", server,
                    session);
            redis("DEL", ready);
        }
    }

    /**
     * 模拟第一次没有发出，Redis 到期巡检以相同原号投递完整消息，最终只有一个订单。
     * @throws Exception 无法观察原号恢复或实际订单
     */
    @Test
    @org.junit.jupiter.api.condition.EnabledIfSystemProperty(named = "bethere.purchase.handoff", matches = "broker")
    void restoresUnconfirmedApplicationThroughRedisInspection() throws Exception {
        long session = publish(1);
        UUID id = UUID.randomUUID();
        index.lookup(session, id);
        await().atMost(Duration.ofSeconds(10)).until(() -> admission.latestSnapshot()
                .filter(sample -> !sample.paused() && Instant.now().isBefore(sample.validUntil())).isPresent());
        var message = new OrderLockMessage(id);
        doReturn(OrderLockProducer.SendResult.CONFIRMATION_UNKNOWN).doCallRealMethod()
                .when(producer).sendApplication(eq(message), anyString());
        assertUnknown(submit(session, id, "user-fixture", false));
        assertThat(queries.findForUser(901, id)).isEmpty();
        inspection.inspectDue(Instant.now().plusSeconds(60), 32);
        long order = awaitOrder(id);
        assertThat(submit(session, id, "user-fixture", true).body().path("order").path("id").longValue())
                .isEqualTo(order);
        verify(producer, org.mockito.Mockito.times(2)).sendApplication(eq(message), anyString());
    }

    /**
     * 同一原号先只有 Redis 预占，主库受理后才可回填。命中不续期，结清删除快照并使并发旧回填失效。
     * @throws Exception 无法取得真实组件回执或原号查询结果
     */
    @Test
    void cachesOnlyCommittedPendingForItsOwnerAndFencesLateFills() throws Exception {
        long session = publish(1);
        UUID id = UUID.randomUUID();
        String path = "/api/purchase-requests/" + id;
        String key = "bethere:pending:" + versions.serverId() + ":" + id;
        var cmd = command(session, 901, id);
        var held = (PurchaseReservationResult.Held) reserve(cmd);
        assertThat(request("GET", path, "user-fixture", "").status()).isEqualTo(404);
        // 模拟受理前查无产生的短期读者凭据已被淘汰。
        redis("DEL", key);
        assertThat(registration.accept(cmd, held.reservation(), versions.serverId()))
                .isInstanceOf(PurchaseRegistrationService.Registered.class);
        jdbc.update("UPDATE purchase_request SET next_retry_at = next_retry_at + 3600 WHERE request_id = UNHEX(?)",
                id.toString().replace("-", ""));
        var first = request("GET", path, "user-fixture", "");
        assertThat(first.body().path("progress").asString()).isEqualTo("PENDING");
        assertThat(redis("GET", key)).isEqualTo("P:901:" + session);
        String expiry = redis("PEXPIRETIME", key);
        var hits = meters.get("bethere.purchase.get.pending.hits").counter();
        double before = hits.count();
        var cached = request("GET", path, "user-fixture", "");
        assertThat(cached.body()).isEqualTo(first.body());
        assertThat(cached.cacheControl()).isEqualTo("no-store");
        assertThat(hits.count()).isEqualTo(before + 1);
        assertThat(redis("PEXPIRETIME", key)).isEqualTo(expiry);
        assertThat(request("GET", path, "other-fixture", "").status()).isEqualTo(404);
        // 让旧快照自然过期，然后在慢读者取得回填权后提交锁票。
        redis("PEXPIRE", key, "1");
        await().atMost(Duration.ofSeconds(2)).until(() -> redis("EXISTS", key).equals("0"));
        var reader = index.lookupPending(901, id);
        assertThat(reader.token()).isNotNull();
        var old = queries.findForUser(901, id).orElseThrow();
        assertThat(old.status()).isEqualTo(PurchaseStatus.PENDING);
        assertThat(consumer.consume(new OrderLockMessage(id))).isEqualTo(Acknowledgement.ACKNOWLEDGE);
        assertThat(redis("EXISTS", key)).isEqualTo("0");
        index.cachePending(901, id, old.sessionId(), reader.token());
        assertThat(redis("EXISTS", key)).isEqualTo("0");
        assertThat(request("GET", path, "user-fixture", "").body().path("progress").asString())
                .isEqualTo("AWAITING_PAYMENT");
    }

    /**
     * 端到端验证首投、漏投补发、同号重放、身份、原预占结清及待支付原单查回。
     * @throws Exception 无法完成联合组件调用
     */
    @Test
    void completesHttpPurchasesThroughBrokerAndRecoversSkippedFirstSend() throws Exception {
        long session = publish(2);
        UUID immediate = UUID.randomUUID();
        Reply pending = submit(session, immediate, "user-fixture", false);
        assertThat(pending.status()).isEqualTo(202);
        long firstOrder = awaitOrder(immediate);
        assertThat(submit(session, immediate, "user-fixture", false).body().path("order").path("id").longValue())
                .isEqualTo(firstOrder);
        Reply original = request("GET", "/api/purchase-requests/" + immediate, "user-fixture", "");
        assertThat(original.status()).isEqualTo(200);
        assertThat(original.body().path("progress").asString()).isEqualTo("AWAITING_PAYMENT");
        assertThat(original.body().path("order").path("ticketId").isNull()).isTrue();
        Reply forbidden = request("GET", "/api/purchase-requests/" + immediate, "other-fixture", "");
        assertThat(forbidden.status()).isEqualTo(404);
        assertThat(forbidden.cacheControl()).isEqualTo("no-store");
        Reply wrongRole = request("GET", "/api/purchase-requests/" + immediate, "organizer-fixture", "");
        assertThat(wrongRole.status()).isEqualTo(403);

        UUID skipped = UUID.randomUUID();
        doReturn(false).when(producer).enqueueFirst(argThat(message -> message.purchaseRequestId().equals(skipped)));
        assertThat(submit(session, skipped, "other-fixture", false).status()).isEqualTo(202);
        assertThat(awaitOrder(skipped)).isNotEqualTo(firstOrder);
        assertThat(
                jdbc.queryForObject("SELECT SUM(remaining_quantity) FROM inventory_bucket WHERE session_id = ?",
                        Long.class,
                        session))
                .isZero();
        await().atMost(Duration.ofSeconds(10)).untilAsserted(
                () -> assertThat(redis("HLEN", "bethere:session:" + session + ":1:holders")).isEqualTo("0"));
    }

    /**
     * 归还同步与重复 Redis 写保持幂等，另一台设备能按本人原号找到待支付订单。
     * @throws Exception 本次原号不能在超时内完成锁票、返还或 Redis 核实
     */
    @Test
    void creditsOnceAndKeepsNewOrderOwnerOnLateReturn() throws Exception {
        long session = publish(1);
        UUID first = UUID.randomUUID();
        // 首次真实发请求前，等 Redis 重建原号过滤器并取得有效的准入采样。
        assertThat(index.lookup(session, first).maybe()).isFalse();
        await().atMost(Duration.ofSeconds(10)).until(() -> admission.latestSnapshot()
                .filter(sample -> !sample.paused() && Instant.now().isBefore(sample.validUntil())).isPresent());
        await().atMost(Duration.ofSeconds(10))
                .untilAsserted(() -> assertThat(submit(session, first, "user-fixture", false).status()).isIn(200, 202));
        long order = awaitOrder(first);
        UUID secondDevice = UUID.randomUUID();
        doReturn(new PurchaseReservationResult.OtherRequestInProgress(first)).when(reservations)
                .reserveOrReuse(argThat(cmd -> cmd != null && cmd.requestId().equals(secondDevice)), any(), anyString(),
                        anyBoolean());
        Reply beforeSettlement = submit(session, secondDevice, "user-fixture", false);
        assertThat(beforeSettlement.status()).isEqualTo(200);
        assertThat(beforeSettlement.body().path("requestId").asString()).isEqualTo(first.toString());
        Reply empty = submit(session, UUID.randomUUID(), "other-fixture", false);
        assertThat(empty.body().path("message").asString()).isEqualTo("暂时没有余票");
        String meta = "bethere:session:" + session + ":1";
        await().atMost(Duration.ofSeconds(10))
                .untilAsserted(() -> assertThat(redis("HGET", meta + ":ordered", "901")).isEqualTo(first.toString()));
        Reply otherDevice = submit(session, UUID.randomUUID(), "user-fixture", false);
        assertThat(otherDevice.status()).isEqualTo(200);
        assertThat(otherDevice.body().path("requestId").asString()).isEqualTo(first.toString());
        assertThat(writes.execute(tx -> returns.release(order, "AWAITING_PAYMENT", "CLOSED")).booleanValue()).isTrue();
        await().atMost(Duration.ofSeconds(10))
                .untilAsserted(() -> assertThat(redis("HGET", meta, "quota")).isEqualTo("1"));
        UUID next = UUID.randomUUID();
        assertThat(submit(session, next, "user-fixture", false).status()).isEqualTo(202);
        assertThat(awaitOrder(next)).isNotEqualTo(order);
        await().atMost(Duration.ofSeconds(10))
                .untilAsserted(() -> assertThat(redis("HGET", meta + ":ordered", "901")).isEqualTo(next.toString()));
        assertThat(versions.creditReturnedOrder(new SessionVersion(session, 1), versions.serverId(), 901, first))
                .isEqualTo("APPLIED");
        assertThat(redis("HGET", meta, "quota")).isEqualTo("0");
        assertThat(redis("HGET", meta + ":ordered", "901")).isEqualTo(next.toString());
    }

    /**
     * 三种忙碌原因沿用同一 HTTP 答复，逐笔事件保留各自的内部原因。
     * @throws Exception 测试无法发布场次或发送 HTTP 请求
     */
    @Test
    void recordsDifferentEntryReasonsForTheSameBusyReply() throws Exception {
        long session = publish(2);
        var logger = (Logger) LoggerFactory.getLogger(DefaultPurchaseSubmissionService.class);
        Level originalLevel = logger.getLevel();
        var events = new ListAppender<ILoggingEvent>();
        events.start();
        logger.addAppender(events);
        logger.setLevel(Level.DEBUG);
        try {
            for (var problem : List.of(PurchaseReservationResult.Problem.OVERLOADED,
                    PurchaseReservationResult.Problem.BREAKER_OPEN,
                    PurchaseReservationResult.Problem.CONNECTION_FAILED)) {
                UUID id = UUID.randomUUID();
                doReturn(problem).when(reservations).reserveOrReuse(
                        argThat(command -> command != null && command.requestId().equals(id)),
                        any(SessionVersion.class), anyString(), anyBoolean());
                Reply reply = submit(session, id, "user-fixture", false);
                assertThat(reply.status()).isEqualTo(503);
                assertThat(reply.body().path("code").asString()).isEqualTo("BUSY");
                assertThat(events.list).anySatisfy(event -> {
                    var fields = event.getKeyValuePairs();
                    assertThat(fields).anyMatch(field -> "purchase_request_id".equals(field.key)
                            && id.equals(field.value));
                    assertThat(fields).anyMatch(field -> "outcome".equals(field.key)
                            && problem.name().equals(field.value));
                });
            }
        } finally {
            logger.setLevel(originalLevel);
            logger.detachAppender(events);
            events.stop();
        }
    }

    /**
     * 暂停主库采样跨过原有效期，验证入口拒绝新占而原号核实照常。
     * @throws Exception 无法得到实际的采样和主库提交同步点
     */
    @Test
    void stopsNewHttpReservationsWhenTheOriginalSampleExpires() throws Exception {
        long session = publish(3);
        UUID accepted = UUID.randomUUID();
        await().atMost(Duration.ofSeconds(5))
                .until(() -> admission.latestSnapshot().filter(snapshot -> !snapshot.paused()).isPresent());
        assertThat(submit(session, accepted, "user-fixture", false).status()).isEqualTo(202);
        long originalOrder = awaitOrder(accepted);

        var entered = new CountDownLatch(1);
        var resumed = new CountDownLatch(1);
        sqlProbe.on(PurchaseRequestMapper.class, "readTotals", call -> {
            entered.countDown();
            if (!resumed.await(10, TimeUnit.SECONDS)) {
                throw new IllegalStateException("测试未解除采样同步点");
            }
            return call.proceed();
        });
        UUID newRequest = UUID.randomUUID();
        try {
            assertThat(entered.await(3, TimeUnit.SECONDS)).isTrue();
            var previous = admission.latestSnapshot().orElseThrow();
            await().atMost(Duration.ofSeconds(7)).until(() -> !Instant.now().isBefore(previous.validUntil()));
            assertThat(admission.latestSnapshot()).contains(previous);
            Reply busy = submit(session, newRequest, "other-fixture", false);
            assertThat(busy.status()).isEqualTo(503);
            assertThat(busy.body().path("code").asString()).isEqualTo("BUSY");
            assertThat(queries.findForUser(902, newRequest)).isEmpty();
            Reply replay = submit(session, accepted, "user-fixture", true);
            assertThat(replay.status()).isEqualTo(200);
            assertThat(replay.body().path("order").path("id").longValue()).isEqualTo(originalOrder);
        } finally {
            sqlProbe.clear();
            resumed.countDown();
        }
        await().atMost(Duration.ofSeconds(6)).until(() -> admission.latestSnapshot()
                .filter(snapshot -> !snapshot.paused() && Instant.now().isBefore(snapshot.validUntil())).isPresent());
        assertThat(submit(session, newRequest, "other-fixture", false).status()).isEqualTo(202);
        assertThat(awaitOrder(newRequest)).isNotEqualTo(originalOrder);
    }

    /**
     * 主库已提交后让第一次消费交回重投，真实 Broker 再次交付时沿用原券。
     * @throws Exception 联合组件在测试预算内没有完成两次交付
     */
    @Test
    void keepsOneLockWhenTheFirstCommittedDeliveryIsResent() throws Exception {
        long session = publish(2);
        UUID request = UUID.randomUUID();
        var deliveries = new AtomicInteger();
        doAnswer(call -> {
            Acknowledgement result = (Acknowledgement) call.callRealMethod();
            assertThat(result).isEqualTo(Acknowledgement.ACKNOWLEDGE);
            return deliveries.incrementAndGet() == 1 ? Acknowledgement.RETRY : result;
        }).when(consumer).consume(argThat(message -> message != null && message.purchaseRequestId().equals(request)));

        assertThat(submit(session, request, "user-fixture", false).status()).isEqualTo(202);
        long originalOrder = awaitOrder(request);
        await().atMost(Duration.ofSeconds(24)).until(() -> deliveries.get() >= 2);
        assertThat(awaitOrder(request)).isEqualTo(originalOrder);
        assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM ticket_order WHERE session_id = ?", Long.class, session))
                .isEqualTo(1);
        assertThat(jdbc.queryForObject("SELECT SUM(remaining_quantity) FROM inventory_bucket WHERE session_id = ?",
                Long.class, session)).isEqualTo(1);
    }

    /**
     * Broker 暂停期间实际发送没有确认，解除故障后保留原号补发。
     * @throws Exception 真实 Broker 或测试申请无法到达同步点
     */
    @Test
    void recoversTheOriginalRequestAfterTheBrokerDoesNotConfirmSend() throws Exception {
        long session = publish(3);
        UUID warmup = UUID.randomUUID();
        assertThat(submit(session, warmup, "other-fixture", false).status()).isEqualTo(202);
        assertThat(awaitOrder(warmup)).isPositive();

        UUID request = UUID.randomUUID();
        doReturn(false).when(producer).enqueueFirst(argThat(message -> message != null
                && message.purchaseRequestId().equals(request)));
        assertThat(submit(session, request, "user-fixture", false).status()).isEqualTo(202);
        String requestHex = request.toString().replace("-", "");
        assertThat(jdbc.update("UPDATE purchase_request SET next_retry_at = UNIX_TIMESTAMP() + 3600 "
                + "WHERE request_id = UNHEX(?) AND status = 'PENDING'", requestHex)).isEqualTo(1);

        var docker = DockerClientFactory.instance().client();
        try (var permit = producer.tryAcquireSend(new OrderLockMessage(request)).orElseThrow()) {
            docker.pauseContainerCmd(BROKER.getContainerId()).exec();
            try {
                assertThat(permit.send()).isEqualTo(OrderLockProducer.SendResult.CONFIRMATION_UNKNOWN);
            } finally {
                docker.unpauseContainerCmd(BROKER.getContainerId()).exec();
            }
        }
        jdbc.update("UPDATE purchase_request SET next_retry_at = UNIX_TIMESTAMP() - 1 "
                + "WHERE request_id = UNHEX(?) AND status = 'PENDING'", requestHex);
        long locked = awaitOrder(request);
        assertThat(locked).isPositive();
        assertThat(queries.findForUser(901, request).orElseThrow().order().id()).isEqualTo(locked);
        assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM ticket_order WHERE session_id = ?", Long.class, session))
                .isEqualTo(2);
    }

    /**
     * 观察真实 Broker 死信偏移增加，再由主库补发同一个原号并结清告警。
     * @throws Exception Broker、数据库或 HTTP 在预算内没有确认
     */
    @Test
    void confirmsBrokerDeadLetterThenRecoversFromThePendingRequest() throws Exception {
        long session = publish(2);
        UUID request = UUID.randomUUID();
        long originalOffset = deadLetterEndOffset();
        double exhausted = observationCount("message_redelivery_exhausted");
        double recovered = observationCount("message_exhaustion_recovered");
        var withhold = new AtomicBoolean(true);
        doReturn(false).when(producer).enqueueFirst(argThat(message -> message != null
                && message.purchaseRequestId().equals(request)));
        doAnswer(call -> withhold.get() ? Acknowledgement.RETRY : call.callRealMethod())
                .when(consumer)
                .consume(argThat(message -> message != null && message.purchaseRequestId().equals(request)));

        assertThat(submit(session, request, "user-fixture", false).status()).isEqualTo(202);
        String requestHex = request.toString().replace("-", "");
        assertThat(jdbc.update("UPDATE purchase_request SET next_retry_at = UNIX_TIMESTAMP() + 3600 "
                + "WHERE request_id = UNHEX(?) AND status = 'PENDING'", requestHex)).isEqualTo(1);
        try (var permit = producer.tryAcquireSend(new OrderLockMessage(request)).orElseThrow()) {
            assertThat(permit.send()).isEqualTo(OrderLockProducer.SendResult.CONFIRMED);
        }
        await().atMost(Duration.ofSeconds(24))
                .until(() -> observationCount("message_redelivery_exhausted") > exhausted);
        await().pollInterval(Duration.ofSeconds(2)).atMost(Duration.ofSeconds(25))
                .until(() -> deadLetterEndOffset() > originalOffset);
        assertThat(queries.findForUser(901, request).orElseThrow().status()).isEqualTo(PurchaseStatus.PENDING);

        withhold.set(false);
        assertThat(jdbc.update("UPDATE purchase_request SET next_retry_at = UNIX_TIMESTAMP() - 1 "
                + "WHERE request_id = UNHEX(?) AND status = 'PENDING'", requestHex)).isEqualTo(1);
        assertThat(awaitOrder(request)).isPositive();
        await().atMost(Duration.ofSeconds(8)).until(() -> observationCount("message_exhaustion_recovered") > recovered);
        assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM ticket_order WHERE session_id = ?", Long.class, session))
                .isEqualTo(1);
    }

    /**
     * 读 Broker 死信队列实际末尾位置。首次死信生成前没有对应主题。
     * @return 此测试消费组死信队列的末尾总偏移
     * @throws Exception 无法执行容器内 Broker 管理命令
     */
    private long deadLetterEndOffset() throws Exception {
        var status = BROKER.execInContainer("sh", "mqadmin", "topicStatus", "-n", "namesrv:9876",
                "-t", "%DLQ%bethere-lock-consumer");
        return status.getStdout().lines().map(line -> line.strip().split("\\s+"))
                .filter(fields -> fields.length >= 4 && fields[3].matches("[0-9]+"))
                .mapToLong(fields -> Long.parseLong(fields[3])).sum();
    }

    /**
     * 读取指定类别的运行事件计数。
     * @param event 受控指标标签
     * @return 本进程累计记录次数
     */
    private double observationCount(String event) {
        var counter = meters.find("bethere.operation.events").tag("event", event).counter();
        return counter == null ? 0 : counter.count();
    }

    /**
     * 两个场次均查无全局申请号后同时发出预占，合计只能占用一份。
     * @throws Exception 无法协调组件调用
     */
    @Test
    void bindsGlobalRequestAtomicallyAcrossSessions() throws Exception {
        long left = publish(1);
        long right = publish(1);
        UUID id = UUID.randomUUID();
        assertThat(queries.findForSubmission(901, left, id)).isEmpty();
        assertThat(queries.findForSubmission(902, right, id)).isEmpty();
        var gate = new CyclicBarrier(2);
        try (var workers = Executors.newVirtualThreadPerTaskExecutor()) {
            var first = workers.submit(atGate(gate, command(left, 901, id)));
            var second = workers.submit(atGate(gate, command(right, 902, id)));
            List<PurchaseReservationResult> results = List.of(first.get(5, TimeUnit.SECONDS),
                    second.get(5, TimeUnit.SECONDS));
            assertThat(results).contains(PurchaseReservationResult.Problem.REQUEST_CONFLICT)
                    .anyMatch(PurchaseReservationResult.Held.class::isInstance);
        }
        assertThat(Integer.parseInt(redis("HGET", "bethere:session:" + left + ":1", "quota"))
                + Integer.parseInt(redis("HGET", "bethere:session:" + right + ":1", "quota"))).isEqualTo(1);
        boolean leftHeld = redis("HGET", "bethere:session:" + left + ":1", "quota").equals("0");
        assertThat(submit(leftHeld ? right : left, id, leftHeld ? "other-fixture" : "user-fixture", true)
                .body().path("code").asString()).isEqualTo("REQUEST_CONFLICT");
    }

    /**
     * 已经通过旧主库点查的迟到请求不会覆盖原号，其错误归属下的预占留待核查。
     * @throws Exception 无法协调真实预占、锁票和主库复查
     */
    @Test
    void leavesLateConflictingHoldForInspectionAfterOriginalSettles() throws Exception {
        long original = publish(1);
        long late = publish(1);
        UUID id = UUID.randomUUID();
        assertThat(queries.findForSubmission(902, late, id)).isEmpty();

        assertThat(submit(original, id, "user-fixture", false).status()).isEqualTo(202);
        long ticket = awaitOrder(id);
        await().atMost(Duration.ofSeconds(8)).untilAsserted(
                () -> assertThat(redis("HLEN", "bethere:session:" + original + ":1:holders")).isEqualTo("0"));
        SubmitPurchaseCommand stale = command(late, 902, id);
        var held = (PurchaseReservationResult.Held) reserve(stale);
        assertThat(registration.accept(stale, held.reservation(), versions.serverId()))
                .isEqualTo(PurchaseRegistrationService.Problem.REQUEST_CONFLICT);

        assertThat(consumer.consume(new OrderLockMessage(id)))
                .isEqualTo(OrderLockConsumer.Acknowledgement.ACKNOWLEDGE);
        assertThat(queries.findForUser(901, id).orElseThrow().order().id()).isEqualTo(ticket);
        assertThat(queries.findForUser(902, id)).isEmpty();
        assertThat(redis("HGET", "bethere:session:" + late + ":1:holders", "902")).isEqualTo(id.toString());
        assertThat(redis("HGET", "bethere:session:" + late + ":1", "quota")).isEqualTo("0");
    }

    /**
     * Redis 实际取得名额后截断回执，只读核实可继续登记原号。
     * @throws Exception 真实链路或测试同步失败
     */
    @Test
    void verifiesReservationAfterItsReplyWasLost() throws Exception {
        long session = publish(1);
        UUID id = UUID.randomUUID();
        var lost = new AtomicBoolean(true);
        doAnswer(invocation -> {
            Object result = invocation.callRealMethod();
            if (lost.getAndSet(false)) {
                assertThat(result).isInstanceOf(PurchaseReservationResult.Held.class);
                return PurchaseReservationResult.Problem.OUTCOME_UNKNOWN;
            }
            return result;
        }).when(reservations).reserveOrReuse(argThat(cmd -> cmd.requestId().equals(id)),
                any(SessionVersion.class), anyString(), org.mockito.ArgumentMatchers.anyBoolean());
        assertThat(submit(session, id, "user-fixture", false).body().path("code").asString())
                .isEqualTo("OUTCOME_UNKNOWN");
        assertThat(queries.findForUser(901, id)).isEmpty();
        assertThat(redis("HGET", "bethere:session:" + session + ":1", "quota")).isEqualTo("0");
        assertThat(submit(session, id, "user-fixture", true).status()).isEqualTo(202);
        assertThat(awaitOrder(id)).isPositive();
        assertThat(redis("HGET", "bethere:session:" + session + ":1", "quota")).isEqualTo("0");
    }

    /**
     * Redis 重启并读回预占前的同版快照，原号仍待确认，场次等待核查。
     * @throws Exception 无法重启隔离的 Redis 或执行 HTTP
     */
    @Test
    void fencesSameVersionAfterRedisRestoresOlderData() throws Exception {
        long session = publish(1);
        UUID id = UUID.randomUUID();
        String oldServer = versions.serverId();
        String metadata = "bethere:session:" + session + ":1";
        doReturn(true).when(versions).enableIfReady(eq(new SessionVersion(session, 1)), anyString(), anyLong(),
                any());
        redis("HSET", metadata, "state", "READY");
        long stopping = publish(1);
        var pending = new SessionVersion(stopping, 1);
        assertThat(sessionRows.requestPause(pending)).isOne();
        assertThat(versions.stopNewReservations(pending, oldServer)).isTrue();
        assertThat(redis("SAVE")).isEqualTo("OK");
        redis("HSET", metadata, "state", "ENABLED");
        assertThat(reserve(command(session, 901, id)))
                .isInstanceOf(PurchaseReservationResult.Held.class);
        assertThat(redis("HGET", "bethere:session:" + session + ":1", "quota")).isEqualTo("0");
        redis("SHUTDOWN", "NOSAVE");
        await().atMost(Duration.ofSeconds(12)).ignoreExceptions().until(() -> !versions.serverId().equals(oldServer));
        assertThat(redis("HGET", "bethere:session:" + session + ":1", "quota")).isEqualTo("1");
        assertThat(submit(session, id, "user-fixture", true).body().path("code").asString())
                .isEqualTo("OUTCOME_UNKNOWN");
        assertThat(submit(session, UUID.randomUUID(), "other-fixture", false).status()).isEqualTo(503);
        recovery.recover(new SessionVersion(session, 1));
        await().atMost(Duration.ofSeconds(10))
                .untilAsserted(() -> assertThat(entryState(session)).isEqualTo("PAUSED_FOR_INSPECTION"));
        recovery.recover(pending);
        var fenced = sessionRows.findPurchaseEntry(stopping).orElseThrow();
        assertThat(fenced.pauseRequested()).isFalse();
        assertThat(fenced.redisServerId()).isNull();
        assertThat(fenced.entryState()).isEqualTo(com.bethere.session.SessionEntryState.PAUSED_FOR_INSPECTION);
        assertThat(redis("GET", "bethere:session:" + stopping + ":stopped-through:" + versions.serverId()))
                .isEqualTo("1");
        assertThat(queries.findForUser(901, id)).isEmpty();
        assertThat(redis("HGET", "bethere:session:" + session + ":1", "quota")).isEqualTo("1");
        assertThat(redis("HLEN", "bethere:session:" + session + ":1:holders")).isEqualTo("0");
    }

    /**
     * 消费确认后从同版的主库售罄终态补做 Redis 暂停。
     * @throws Exception 无法构造或核对组件故障
     */
    @Test
    void resumesSoldOutPauseAfterConsumerAcknowledges() throws Exception {
        long session = publish(1);
        var version = new SessionVersion(session, 1);
        UUID id = UUID.randomUUID();
        var held = (PurchaseReservationResult.Held) reserve(command(session, 901, id));
        assertThat(registration.accept(command(session, 901, id), held.reservation(), versions.serverId()))
                .isInstanceOf(PurchaseRegistrationService.Registered.class);
        String path = "/api/purchase-requests/" + id;
        jdbc.update("UPDATE purchase_request SET next_retry_at = next_retry_at + 3600 WHERE request_id = UNHEX(?)",
                id.toString().replace("-", ""));
        String cacheKey = "bethere:pending:" + versions.serverId() + ":" + id;
        assertThat(request("GET", path, "user-fixture", "").body().path("progress").asString()).isEqualTo("PENDING");
        assertThat(redis("GET", cacheKey)).isEqualTo("P:901:" + session);
        UUID other = UUID.randomUUID();
        assertThat(registration.accept(command(session, 902, other), new PurchaseReservation(session, 1, 902, other),
                versions.serverId()))
                .isInstanceOf(PurchaseRegistrationService.Registered.class);
        assertThat(locks.lockTicket(other)).isInstanceOf(com.bethere.order.lock.OrderLockResult.Locked.class);

        doThrow(new ResultUnavailableException(new IllegalStateException("截断 Redis 暂停")))
                .when(versions).stopNewReservations(eq(version), anyString());
        var acknowledgement = new CompletableFuture<OrderLockConsumer.Acknowledgement>();
        doAnswer(invocation -> {
            var result = (OrderLockConsumer.Acknowledgement) invocation.callRealMethod();
            acknowledgement.complete(result);
            return result;
        }).when(consumer).consume(new OrderLockMessage(id));
        try (var permit = producer.tryAcquireSend(new OrderLockMessage(id)).orElseThrow()) {
            assertThat(permit.send()).isEqualTo(OrderLockProducer.SendResult.CONFIRMED);
        }
        assertThat(acknowledgement.get(30, TimeUnit.SECONDS))
                .isEqualTo(OrderLockConsumer.Acknowledgement.ACKNOWLEDGE);
        assertThat(queries.findForUser(901, id).orElseThrow().failureReason())
                .isEqualTo(PurchaseFailureReason.SOLD_OUT);
        assertThat(redis("EXISTS", cacheKey)).isEqualTo("0");
        assertThat(request("GET", path, "user-fixture", "").body().path("failureReason").asString())
                .isEqualTo("SOLD_OUT");
        assertThat(entryState(session)).isEqualTo("OPEN");
        try (var restarted = new SpringApplicationBuilder(BeThereApplication.class).web(WebApplicationType.NONE)
                .run("--spring.datasource.url=" + MYSQL.getJdbcUrl(),
                        "--spring.datasource.username=" + MYSQL.getUsername(),
                        "--spring.datasource.password=" + MYSQL.getPassword(),
                        "--bethere.purchase.redis.uri=redis://" + REDIS.getHost() + ":" + REDIS.getMappedPort(6379),
                        "--bethere.purchase.entry-scan-delay=1h",
                        "--bethere.reservation.scan-delay=1h")) {
            await().atMost(Duration.ofSeconds(10))
                    .untilAsserted(() -> assertThat(entryState(session)).isEqualTo("PAUSED_FOR_INSPECTION"));
            assertThat(restarted.getBean(RedisReservationVersionStore.class).readState(version))
                    .isEqualTo(RedisReservationVersionStore.State.PAUSED);
        }
        assertThat(redis("HGET", "bethere:session:" + session + ":1:holders", "901")).isEqualTo(id.toString());
        Reply missing = submit(session, UUID.randomUUID(), "other-fixture", true);
        assertThat(missing.status()).isEqualTo(409);
        assertThat(missing.body().path("code").asString()).isEqualTo("RESERVATION_NOT_FOUND");
    }

    /**
     * 主库基线已丢失时立即拒绝新占，扫描暂停后仍区分未知与真正查无。
     * @throws Exception 无法读取实际 Redis、MySQL 或用户回复
     */
    @Test
    void refusesUnverifiedBaselineBeforeAndAfterScanning() throws Exception {
        long session = publish(2);
        var version = new SessionVersion(session, 1);
        UUID held = UUID.randomUUID();
        UUID absent = UUID.randomUUID();
        assertThat(reserve(command(session, 901, held))).isInstanceOf(PurchaseReservationResult.Held.class);
        String metadata = "bethere:session:" + session + ":1";
        String quota = redis("HGET", metadata, "quota");
        assertThat(quota).isEqualTo("1");

        clearBaseline(session);
        Reply fresh = submit(session, absent, "other-fixture", false);
        assertThat(fresh.status()).isEqualTo(503);
        assertThat(fresh.body().path("code").asString()).isEqualTo("ENTRY_NOT_READY");
        assertThat(entryState(session)).isEqualTo("OPEN");
        assertThat(redis("HGET", metadata, "quota")).isEqualTo(quota);
        assertThat(redis("HLEN", metadata + ":holders")).isEqualTo("1");
        assertThat(queries.findForUser(902, absent)).isEmpty();

        recovery.recover(version);
        assertThat(entryState(session)).isEqualTo("PAUSED_FOR_INSPECTION");
        assertThat(versions.readState(version)).isEqualTo(RedisReservationVersionStore.State.PAUSED);
        assertUnknown(submit(session, held, "user-fixture", true));
        assertUnknown(submit(session, absent, "other-fixture", true));
        assertThat(queries.findForUser(901, held)).isEmpty();
        assertThat(redis("HGET", metadata, "quota")).isEqualTo(quota);
        assertThat(redis("HGET", metadata + ":holders", "901")).isEqualTo(held.toString());
    }

    /**
     * Lua 返回原占用后立即作废基线，持场次共享锁的登记也必须保留原号待核实。
     * @throws Exception 无法等待组件或读取独立事实
     */
    @Test
    void rechecksBaselineAfterRedisHasAlreadyReserved() throws Exception {
        long session = publish(1);
        UUID id = UUID.randomUUID();
        doAnswer(invocation -> {
            Object result = invocation.callRealMethod();
            assertThat(result).isInstanceOf(PurchaseReservationResult.Held.class);
            clearBaseline(session);
            return result;
        }).when(reservations).reserveOrReuse(argThat(cmd -> cmd.requestId().equals(id)),
                any(SessionVersion.class), anyString(), org.mockito.ArgumentMatchers.anyBoolean());

        assertUnknown(submit(session, id, "user-fixture", false));
        assertThat(queries.findForUser(901, id)).isEmpty();
        assertThat(redis("HGET", "bethere:session:" + session + ":1:holders", "901")).isEqualTo(id.toString());
    }

    /**
     * 使用真实令牌桶拒绝不同的新号，按 Mapper 实际调用核对两类前置查询，再构造同等负载下的布隆误判。
     * @throws Exception 无法控制真实组件或读取 HTTP 结果
     */
    @Test
    void skipsBothWarmEntryReadsAndConfirmsBloomFalsePositives() throws Exception {
        long session = publish(5);
        UUID fresh = UUID.randomUUID();
        UUID collision = UUID.randomUUID();
        assertThat(submit(session, UUID.randomUUID(), "user-fixture", true).status()).isEqualTo(409);
        assertThat(index.lookup(session, fresh).route()).isNotNull();
        String ledger = "bethere:reservation-ledger:" + versions.serverId();
        String script = """
                local h=redis.sha1hex(ARGV[1])
                local a=tonumber(string.sub(h,1,6),16)
                local b=tonumber(string.sub(h,7,12),16)*2+1
                for i=0,5 do redis.call('SETBIT',KEYS[1],(a+i*b)%16777216,1) end
                return 1
                """;
        redis("EVAL", script, "1", "bethere:purchase-filter:bits", collision.toString());
        assertThat(index.lookup(session, collision).maybe()).isTrue();
        var requestReads = new AtomicInteger();
        var sessionReads = new AtomicInteger();
        sqlProbe.on(PurchaseRequestMapper.class, "findById", invocation -> {
            UUID id = (UUID) ((Map<?, ?>) invocation.getArgs()[1]).get("requestId");
            if (id.equals(fresh) || id.equals(collision)) {
                requestReads.incrementAndGet();
            }
            return invocation.proceed();
        });
        sqlProbe.on(TicketSessionMapper.class, "findPurchaseEntry", invocation -> {
            if (((Map<?, ?>) invocation.getArgs()[1]).get("sessionId").equals(session)) {
                sessionReads.incrementAndGet();
            }
            return invocation.proceed();
        });
        try {
            redis("HSET", ledger, "credit", "0", "last", Long.toString(System.currentTimeMillis() + 60000));
            assertThat(submit(session, fresh, "user-fixture", false).body().path("code").asString()).isEqualTo("BUSY");
            assertThat(request("GET", "/api/purchase-requests/" + fresh, "user-fixture", "").status()).isEqualTo(404);
            assertThat(requestReads).hasValue(0);
            assertThat(submit(session, collision, "user-fixture", false).body().path("code").asString())
                    .isEqualTo("BUSY");
            verify(reservations).reserveOrReuse(argThat(cmd -> fresh.equals(cmd.requestId())),
                    eq(new SessionVersion(session, 1)), anyString(), eq(true));
            assertThat(requestReads).hasValue(1);
            assertThat(sessionReads).hasValue(0);
            assertThat(index.lookup(session, fresh).maybe()).isFalse();
            assertThat(redis("HGET", "bethere:session:" + session + ":1", "quota")).isEqualTo("5");
        } finally {
            sqlProbe.clear();
            redis("HDEL", ledger, "credit", "last");
        }
    }

    /**
     * 过滤器丢失时健康 Redis 上的持有者租约阻止逐笔回退；接手后恢复已结清与仅有 Redis 占用的原号。
     * @throws Exception 无法等待租约、查询或真实锁票
     */
    @Test
    void rebuildsSettledAndActiveNumbersWithoutPerRequestFallback() throws Exception {
        long session = publish(2);
        UUID settled = UUID.randomUUID();
        UUID held = UUID.randomUUID();
        assertThat(submit(session, settled, "user-fixture", false).status()).isIn(200, 202);
        long ticket = awaitOrder(settled);
        String active = "bethere:active-purchases:" + versions.serverId();
        await().atMost(Duration.ofSeconds(5)).until(() -> redis("HEXISTS", active, settled.toString()).equals("0"));
        // 历史 CLOSED 跨过多页，以按二进制主键排序后最大的号核对末页。
        List<String> history = java.util.stream.IntStream.range(0, 257)
                .mapToObj(i -> UUID.randomUUID().toString()).sorted().toList();
        String closed = history.getLast();
        jdbc.batchUpdate(
                """
                        INSERT INTO purchase_request (request_id, session_id, account_id, reservation_version, status, completed_at)
                        VALUES (UUID_TO_BIN(?), ?, 901, 1, 'CLOSED', UNIX_TIMESTAMP())
                        """,
                history.stream().map(id -> new Object[] { id, session }).toList());
        assertThat(reserve(command(session, 902, held))).isInstanceOf(PurchaseReservationResult.Held.class);
        long firstOld = publish(1);
        long secondOld = publish(1);
        jdbc.update("UPDATE ticket_session SET redis_server_id = REPEAT('0', 40) WHERE id IN (?, ?)", firstOld,
                secondOld);
        String owner = "bethere:purchase-filter:owner";
        redis("SET", owner, "abandoned-worker", "PX", "30000");
        redis("DEL", "bethere:purchase-filter:bits");
        var reads = new AtomicInteger();
        var largestPage = new AtomicInteger();
        var bindingPages = new AtomicInteger();
        var largestBindingPage = new AtomicInteger();
        sqlProbe.on(PurchaseRequestMapper.class, "scanFilterIds", call -> {
            var page = (List<?>) call.proceed();
            largestPage.accumulateAndGet(page.size(), Math::max);
            return page;
        });
        sqlProbe.on(TicketSessionMapper.class, "findOtherBindings", call -> {
            var page = (List<?>) call.proceed();
            if (!page.isEmpty()) {
                largestBindingPage.accumulateAndGet(page.size(), Math::max);
                bindingPages.incrementAndGet();
            }
            return page;
        });
        sqlProbe.on(PurchaseRequestMapper.class, "findById", call -> {
            if (settled.equals(((Map<?, ?>) call.getArgs()[1]).get("requestId"))) {
                reads.incrementAndGet();
            }
            return call.proceed();
        });
        try (var callers = Executors.newVirtualThreadPerTaskExecutor()) {
            long started = System.nanoTime();
            var post = callers.submit(() -> submit(session, settled, "user-fixture", true));
            var get = callers.submit(() -> request("GET", "/api/purchase-requests/" + settled, "user-fixture", ""));
            assertThat(post.get(10, TimeUnit.SECONDS).status()).isEqualTo(503);
            assertThat(get.get(10, TimeUnit.SECONDS).status()).isEqualTo(503);
            assertThat(System.nanoTime() - started).isGreaterThanOrEqualTo(TimeUnit.SECONDS.toNanos(3));
            assertThat(reads).hasValue(0);
            redis("PEXPIRE", owner, "1");
            assertThat(index.lookup(session, settled).maybe()).isTrue();
            assertThat(largestPage).hasValue(32);
            assertThat(largestBindingPage).hasValue(1);
            assertThat(bindingPages.get()).isGreaterThanOrEqualTo(2);
        } finally {
            sqlProbe.clear();
        }
        assertThat(index.lookup(session, held).maybe()).isTrue();
        assertThat(
                request("GET", "/api/purchase-requests/" + closed, "user-fixture", "").body().path("status").asString())
                .isEqualTo("CLOSED");
        assertThat(awaitOrder(settled)).isEqualTo(ticket);
        assertThat(submit(session, held, "other-fixture", true).status()).isIn(200, 202);
    }

    /**
     * 同版停占成功后丢失 Java 回执，新号已被挡住，进程从持久待办补确认，旧占用仍能登记。
     * @throws Exception 无法控制或核对原占用
     */
    @Test
    void confirmsAnAlreadyExecutedPauseWithoutLosingTheOriginalHold() throws Exception {
        long session = publish(2);
        UUID held = UUID.randomUUID();
        var version = new SessionVersion(session, 1);
        assertThat(reserve(command(session, 901, held))).isInstanceOf(PurchaseReservationResult.Held.class);
        var once = new AtomicBoolean(true);
        doReturn(false).doAnswer(call -> {
            Object reply = call.callRealMethod();
            if (once.getAndSet(false)) {
                throw new ResultUnavailableException(new IllegalStateException("丢失已执行的停占回执"));
            }
            return reply;
        }).when(versions).stopNewReservations(eq(version), anyString());
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> entries.pauseForInspection(version))
                .isInstanceOf(ResultUnavailableException.class);
        assertThat(sessionRows.findPurchaseEntry(session).orElseThrow().pauseRequested()).isTrue();
        assertThat(versions.readState(version)).isEqualTo(RedisReservationVersionStore.State.ENABLED);
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> entries.pauseForInspection(version))
                .isInstanceOf(ResultUnavailableException.class);
        var waiting = sessionRows.findPurchaseEntry(session).orElseThrow();
        assertThat(waiting.pauseRequested()).isTrue();
        assertThat(waiting.pauseTargetServer()).isEqualTo(versions.serverId());
        assertThat(reserve(command(session, 902, UUID.randomUUID())))
                .isEqualTo(PurchaseReservationResult.Problem.VERSION_NOT_READY);
        assertThat(submit(session, held, "user-fixture", true).status()).isIn(200, 202);
        recovery.recover(version);
        var done = sessionRows.findPurchaseEntry(session).orElseThrow();
        assertThat(done.pauseRequested()).isFalse();
        assertThat(done.pauseTargetServer()).isNull();
        assertThat(entryState(session)).isEqualTo("PAUSED_FOR_INSPECTION");
    }

    /**
     * 让实际 Redis 超过命令超时，已受理的原号通过 POST 和 GET 各自的主库预算返回本人原券。
     * @throws Exception 独立组件、客户端或查询故障
     */
    @Test
    void readsAnAcceptedNumberDuringRedisTimeouts() throws Exception {
        long session = publish(1);
        UUID id = UUID.randomUUID();
        assertThat(submit(session, id, "user-fixture", false).status()).isIn(200, 202);
        long ticket = awaitOrder(id);
        redis("CLIENT", "PAUSE", "3200", "ALL");
        try (var callers = Executors.newVirtualThreadPerTaskExecutor()) {
            var post = callers.submit(() -> submit(session, id, "user-fixture", true));
            var get = callers.submit(() -> request("GET", "/api/purchase-requests/" + id, "user-fixture", ""));
            for (var pending : List.of(post, get)) {
                Reply reply = pending.get(6, TimeUnit.SECONDS);
                assertThat(reply.status()).isEqualTo(200);
                assertThat(reply.body().path("order").path("id").asLong()).isEqualTo(ticket);
            }
        } finally {
            redis("PING");
        }
    }

    /**
     * 已读到可信查无后基线若消失，仍返回待确认。
     * @throws Exception 无法读取中间件及 HTTP
     */
    @Test
    void rechecksBaselineBeforeReportingThatReservationIsMissing() throws Exception {
        long session = publish(1);
        var version = new SessionVersion(session, 1);
        UUID id = UUID.randomUUID();
        doAnswer(invocation -> {
            Object result = invocation.callRealMethod();
            assertThat(result).isEqualTo(java.util.Optional.empty());
            clearBaseline(session);
            return result;
        }).when(reservations).findExistingReservation(eq(version), anyString(), eq(901L), eq(id));

        assertUnknown(submit(session, id, "user-fixture", true));
        assertThat(queries.findForUser(901, id)).isEmpty();
        assertThat(redis("HGET", "bethere:session:" + session + ":1", "quota")).isEqualTo("1");
    }

    /**
     * 主库的期望实例与实际 Redis 不同时，执行脚本也不能占用名额。已发现的损坏持续保持待确认。
     * @throws Exception 无法检查实际 Redis、主库或 HTTP
     */
    @Test
    void fencesMismatchedInstanceAndPreservesKnownContinuityLoss() throws Exception {
        long session = publish(1);
        var version = new SessionVersion(session, 1);
        UUID id = UUID.randomUUID();
        String actual = versions.serverId();
        index.lookup(session, id);
        String different = ("0".equals(actual.substring(0, 1)) ? "1" : "0") + actual.substring(1);
        String metadata = "bethere:session:" + session + ":1";
        jdbc.update("UPDATE ticket_session SET redis_server_id = ? WHERE id = ?", different, session);
        assertThat(submit(session, id, "user-fixture", false).body().path("code").asString())
                .isEqualTo("ENTRY_NOT_READY");
        assertUnknown(submit(session, id, "user-fixture", true));
        assertThat(redis("HGET", metadata, "quota")).isEqualTo("1");
        assertThat(queries.findForUser(901, id)).isEmpty();

        jdbc.update("UPDATE ticket_session SET redis_server_id = ? WHERE id = ?", actual, session);
        redis("HSET", metadata, "state", "CORRUPT");
        recovery.recover(version);
        assertThat(entryState(session)).isEqualTo("PAUSED_FOR_INSPECTION");
        assertThat(jdbc.queryForObject("SELECT redis_server_id FROM ticket_session WHERE id = ?", String.class,
                session)).isNull();
        redis("HSET", metadata, "state", "PAUSED");
        assertUnknown(submit(session, id, "user-fixture", true));
        assertThat(redis("HGET", metadata, "quota")).isEqualTo("1");
    }

    /**
     * 甲的首次 HTTP 在 Lua 扣完末张后丢失回执。可信暂停、领取截止及首轮查库故障均须保留原号。
     * @throws Exception 独立组件读取或真实锁票超时
     */
    @Test
    void recoversLastTicketWithoutClientRetryAcrossPauseAndPurchaseDeadline() throws Exception {
        long session = publish(1, Duration.ofSeconds(8));
        var version = new SessionVersion(session, 1);
        String meta = "bethere:session:" + session + ":1";
        UUID id = UUID.randomUUID();
        var original = new AtomicReference<Instant>();
        doAnswer(invocation -> {
            var held = (PurchaseReservationResult.Held) invocation.callRealMethod();
            original.set(held.arrivedAt());
            return PurchaseReservationResult.Problem.OUTCOME_UNKNOWN;
        }).when(reservations).reserveOrReuse(argThat(cmd -> cmd.requestId().equals(id)), eq(version), anyString(),
                anyBoolean());
        assertThat(submit(session, id, "user-fixture", false).body().path("code").asString())
                .isEqualTo("OUTCOME_UNKNOWN");
        assertThat(redis("HGET", meta + ":holders", "901")).isEqualTo(id.toString());
        assertThat(redis("HGET", "bethere:active-purchases:" + versions.serverId(), id.toString()))
                .isEqualTo(session + ":1:901");
        long due = Long.parseLong(redis("ZSCORE", meta + ":due", "901:" + id));
        assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM purchase_request WHERE request_id=UNHEX(?)",
                Long.class, id.toString().replace("-", ""))).isZero();
        assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM ticket_order WHERE session_id=?", Long.class, session))
                .isZero();
        assertThat(jdbc.queryForObject("SELECT SUM(remaining_quantity) FROM inventory_bucket WHERE session_id=?",
                Long.class, session)).isEqualTo(1);
        assertThat(submit(session, UUID.randomUUID(), "other-fixture", false).body().path("code").asString())
                .isEqualTo("NO_QUOTA_AVAILABLE");
        entries.pauseForInspection(version);
        recovery.recover(version);
        assertThat(entryState(session)).isEqualTo("PAUSED_FOR_INSPECTION");
        // 等自然到期，首次巡检注入数据库临时不可用，下轮按延期分数接续。
        await().atMost(Duration.ofSeconds(20)).until(() -> System.currentTimeMillis() >= due);
        sqlProbe.on(PurchaseRequestMapper.class, "findById", invocation -> {
            throw new DataAccessResourceFailureException("主库暂不可读");
        });
        try {
            inspection.inspectDue(Instant.now(), 32);
        } finally {
            sqlProbe.clear();
        }
        assertThat(queries.findForUser(901, id)).isEmpty();
        assertThat(redis("HGET", meta, "quota")).isEqualTo("0");
        long next = Long.parseLong(redis("ZSCORE", meta + ":due", "901:" + id));
        assertThat(next).isGreaterThan(due);
        inspection.inspectDue(Instant.ofEpochMilli(next), 32);
        long ticket = awaitOrder(id);
        var finalReply = request("GET", "/api/purchase-requests/" + id, "user-fixture", "").body();
        assertThat(finalReply.path("status").asString()).isEqualTo("SUCCEEDED");
        assertThat(finalReply.path("order").path("id").longValue()).isEqualTo(ticket);
        assertThat(finalReply.path("order").path("userId").longValue()).isEqualTo(901);
        assertThat(finalReply.path("order").path("sessionId").longValue()).isEqualTo(session);
        assertThat(finalReply.path("order").path("purchaseRequestId").asString()).isEqualTo(id.toString());
        var arrived = jdbc.queryForObject("SELECT arrived_at FROM purchase_request WHERE request_id=UNHEX(?)",
                BigDecimal.class, id.toString().replace("-", ""));
        assertThat(arrived).isEqualByComparingTo(BigDecimal.valueOf(original.get().getEpochSecond())
                .add(BigDecimal.valueOf(original.get().getNano(), 9)));
        assertThat(jdbc.queryForObject("SELECT SUM(remaining_quantity) FROM inventory_bucket WHERE session_id=?",
                Long.class, session)).isZero();
        assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM ticket_order WHERE session_id=?", Long.class, session))
                .isOne();
        await().atMost(Duration.ofSeconds(5)).until(() -> redis("HLEN", meta + ":arrivals").equals("0"));
        assertThat(redis("HGET", meta, "quota")).isEqualTo("0");
    }

    /**
     * 单号丢失原始时间时保留占用。恢复证据后按原时间登记，入场期已结束则按失败终态返还一次。
     * @throws Exception 主库、Redis 或锁票消费未完成
     */
    @Test
    void waitsForArrivalEvidenceAndHonorsUseDeadline() throws Exception {
        long session = publish(1, Duration.ofSeconds(4));
        UUID id = UUID.randomUUID();
        reserve(command(session, 901, id));
        String meta = "bethere:session:" + session + ":1";
        String original = redis("HGET", meta + ":arrivals", id.toString());
        redis("HDEL", meta + ":arrivals", id.toString());
        Instant due = Instant.now().plusSeconds(16);
        inspection.inspectDue(due, 32);
        assertThat(queries.findForUser(901, id)).isEmpty();
        assertThat(redis("HGET", meta + ":holders", "901")).isEqualTo(id.toString());
        assertThat(redis("HGET", meta, "quota")).isEqualTo("0");
        jdbc.update("UPDATE ticket_session SET admission_end=sale_end WHERE id=?", session);
        Instant end = sessionRows.findPurchaseEntry(session).orElseThrow().saleWindow().end();
        await().atMost(Duration.ofSeconds(7)).until(() -> !Instant.now().isBefore(end));
        redis("HSET", meta + ":arrivals", id.toString(), original);
        inspection.inspectDue(due.plusSeconds(16), 32);
        await().atMost(Duration.ofSeconds(12)).untilAsserted(() -> {
            assertThat(queries.findForUser(901, id).orElseThrow().failureReason())
                    .isEqualTo(PurchaseFailureReason.PAYMENT_WINDOW_TOO_SHORT);
            assertThat(redis("HGET", meta, "quota")).isEqualTo("1");
        });
        inspection.inspectDue(due.plusSeconds(32), 32);
        assertThat(redis("HGET", meta, "quota")).isEqualTo("1");
        assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM ticket_order WHERE session_id=?", Long.class, session))
                .isZero();
        assertThat(jdbc.queryForObject("SELECT SUM(remaining_quantity) FROM inventory_bucket WHERE session_id=?",
                Long.class, session)).isOne();
    }

    /**
     * 两个巡检和一次跨领取截止的原号重试同时进入受理，确认只有胜者安排首投。
     * @throws Exception 三次登记调用或 MQ 消费未完成
     */
    @Test
    void retryAndTwoInspectorsShareOneAcceptance() throws Exception {
        long session = publish(1, Duration.ofSeconds(4));
        UUID id = UUID.randomUUID();
        var held = (PurchaseReservationResult.Held) reserve(command(session, 901, id));
        Instant cutoff = sessionRows.findPurchaseEntry(session).orElseThrow().saleWindow().end();
        await().atMost(Duration.ofSeconds(6)).until(() -> !Instant.now().isBefore(cutoff));
        var gate = new CyclicBarrier(3);
        if (registrationSettings.mode() == RegistrationSettings.Mode.ADAPTIVE) {
            // 三次调用可能合成一批，不能要求并行执行三个 INSERT。
            doAnswer(call -> {
                gate.await(6, TimeUnit.SECONDS);
                return call.callRealMethod();
            }).when(registration).accept(any(), eq(held.reservation()), anyString());
        } else {
            sqlProbe.on(PurchaseRequestMapper.class, "insertPending", invocation -> {
                var args = (Map<?, ?>) invocation.getArgs()[1];
                if (held.reservation().equals(args.get("reservation"))) {
                    gate.await(6, TimeUnit.SECONDS);
                }
                return invocation.proceed();
            });
        }
        try (var workers = Executors.newVirtualThreadPerTaskExecutor()) {
            Instant due = cutoff.plusSeconds(20);
            var first = workers.submit(() -> inspection.inspectDue(due, 32));
            var second = workers.submit(() -> inspection.inspectDue(due, 32));
            var response = workers.submit(() -> submit(session, id, "user-fixture", false));
            assertThat(response.get(10, TimeUnit.SECONDS).status()).isIn(200, 202);
            first.get(10, TimeUnit.SECONDS);
            second.get(10, TimeUnit.SECONDS);
        } finally {
            sqlProbe.clear();
        }
        assertThat(awaitOrder(id)).isPositive();
        verify(producer).enqueueFirst(new OrderLockMessage(id));
        assertThat(jdbc.queryForObject("SELECT SUM(remaining_quantity) FROM inventory_bucket WHERE session_id=?",
                Long.class, session)).isZero();
    }

    /**
     * 等到旧申请经真实 MQ 到终态才重开。旧全局映射仅剩索引时也可清理，迟到重跑保留新版同号占用。
     * @throws Exception 无法核对真实组件的排清或重开进度
     */
    @Test
    void drainsOldRequestsAndClearsOrphanWithoutRemovingNewSameNumber() throws Exception {
        long session = publish(3);
        long otherSession = publish(1);
        var first = new SessionVersion(session, 1);
        var second = new SessionVersion(session, 2);
        String server = versions.serverId();
        String active = "bethere:active-purchases:" + server;
        String oldMeta = "bethere:session:" + session + ":1";
        String newMeta = "bethere:session:" + session + ":2";
        UUID acceptedId = UUID.randomUUID();
        UUID orphanId = UUID.randomUUID();
        var accepted = (PurchaseReservationResult.Held) reserve(command(session, 901, acceptedId));
        assertThat(registration.accept(command(session, 901, acceptedId), accepted.reservation(), server))
                .isInstanceOf(PurchaseRegistrationService.Registered.class);
        jdbc.update("UPDATE purchase_request SET next_retry_at = next_retry_at + 3600 WHERE request_id = UNHEX(?)",
                acceptedId.toString().replace("-", ""));
        var orphan = (PurchaseReservationResult.Held) reserve(command(session, 902, orphanId));
        redis("HDEL", oldMeta + ":holders", "902");
        redis("ZREM", oldMeta + ":due", "902:" + orphanId);
        entries.invalidateContinuity(first);
        recovery.recover(first);
        recovery.recover(second);
        assertThat(entryState(session)).isEqualTo("REBUILDING");
        assertThat(versions.readState(second)).isEqualTo(RedisReservationVersionStore.State.ABSENT);
        assertThat(registration.accept(command(session, 902, orphanId), orphan.reservation(), server))
                .isIn(PurchaseRegistrationService.Problem.RESERVATION_UNVERIFIED,
                        PurchaseRegistrationService.Problem.ENTRY_CHANGED);
        UUID otherId = UUID.randomUUID();
        assertThat(submit(otherSession, otherId, "other-fixture", false).status()).isEqualTo(202);
        long otherOrder = awaitOrder(otherId);
        Reply otherProgress = request("GET", "/api/purchase-requests/" + otherId, "other-fixture", "");
        assertThat(otherProgress.body().path("order").path("id").longValue()).isEqualTo(otherOrder);
        assertThat(otherProgress.body().path("progress").asString()).isEqualTo("AWAITING_PAYMENT");
        assertThat(entryState(session)).isEqualTo("REBUILDING");
        assertThat(request("GET", "/api/purchase-requests/" + acceptedId, "user-fixture", "").body().path("status")
                .asString())
                .isEqualTo("PENDING");

        try (var permit = producer.tryAcquireSend(new OrderLockMessage(acceptedId)).orElseThrow()) {
            assertThat(permit.send()).isEqualTo(OrderLockProducer.SendResult.CONFIRMED);
        }
        assertThat(awaitOrder(acceptedId)).isPositive();
        var lost = new AtomicBoolean();
        doAnswer(invocation -> {
            Object reply = invocation.callRealMethod();
            if (lost.compareAndSet(false, true)) {
                throw new ResultUnavailableException(new IllegalStateException("丢失旧映射清理回执"));
            }
            return reply;
        }).when(versions).cleanBefore(eq(second), eq(server), eq("H:0"));
        await().atMost(Duration.ofSeconds(10)).until(() -> {
            recovery.recover(second);
            return versions.readState(second) == RedisReservationVersionStore.State.ENABLED;
        });
        assertThat(lost).isTrue();
        assertThat(redis("HGET", active, orphanId.toString())).isEmpty();
        assertThat(redis("HGET", newMeta, "quota")).isEqualTo("2");
        assertThat(reservations.reserveOrReuse(command(session, 902, orphanId), second, server, true))
                .isInstanceOf(PurchaseReservationResult.Held.class);
        assertThat(versions.cleanBefore(second, server, "H:0")).isEqualTo("DONE");
        assertThat(reservations.postponeIfHeld(
                new RedisReservationStore.DueReservation(orphan.reservation(), orphan.arrivedAt(), server),
                Instant.now().plusSeconds(30))).isFalse();
        assertThat(reservations.settleIfHeld(orphan.reservation(), RedisReservationStore.Settlement.CLOSED)).isFalse();
        assertThat(versions.prepareIfAbsent(second, server, 2L,
                new TimeWindow(Instant.now().minusSeconds(60), Instant.now().plusSeconds(60))))
                .isTrue();
        var opened = sessionRows.findPurchaseEntry(session).orElseThrow();
        assertThat(versions.enableIfReady(second, server, opened.prepareQuota(), opened.saleWindow())).isTrue();
        assertThat(redis("HGET", active, orphanId.toString())).isEqualTo(session + ":2:902");
        assertThat(redis("HGET", newMeta + ":holders", "902")).isEqualTo(orphanId.toString());
        assertThat(redis("HGET", newMeta, "quota")).isEqualTo("1");
        assertThat(redis("HGET", "bethere:reservation-ledger:" + server, "count"))
                .isEqualTo(redis("HLEN", active));
    }

    /**
     * 真实准备成功但回执丢失、暂不可读或启用回执丢失时，恢复任务接续同一个版本。
     * @throws Exception 无法注入故障或观察真实 Redis
     */
    @Test
    void resumesSameReadyVersionAfterTransientAndLostReplies() throws Exception {
        long session = publish(3);
        var first = new SessionVersion(session, 1);
        var second = new SessionVersion(session, 2);
        String server = versions.serverId();
        entries.pauseForInspection(first);
        recovery.recover(first);
        var lostPrepare = new AtomicBoolean();
        doAnswer(invocation -> {
            assertThat(invocation.callRealMethod()).isEqualTo(true);
            lostPrepare.set(true);
            throw new ResultUnavailableException(new IllegalStateException("丢失准备回执"));
        }).when(versions).prepareIfAbsent(eq(second), eq(server), eq(3L), any());
        await().atMost(Duration.ofSeconds(8)).until(() -> {
            recovery.recover(second);
            return lostPrepare.get();
        });
        assertThat(entryState(session)).isEqualTo("REBUILDING");
        assertThat(versions.readState(second)).isEqualTo(RedisReservationVersionStore.State.READY);

        var transientRead = new AtomicBoolean();
        doAnswer(invocation -> {
            if (transientRead.compareAndSet(false, true)) {
                throw new ResultUnavailableException(new IllegalStateException("Redis 暂时不可读"));
            }
            return invocation.callRealMethod();
        }).when(versions).readState(second);
        recovery.recover(second);
        assertThat(entryState(session)).isEqualTo("REBUILDING");

        var lostEnable = new AtomicBoolean();
        doAnswer(invocation -> {
            Object outcome = invocation.callRealMethod();
            if (lostEnable.compareAndSet(false, true)) {
                throw new ResultUnavailableException(new IllegalStateException("丢失启用回执"));
            }
            return outcome;
        }).when(versions).enableIfReady(eq(second), eq(server), eq(3L), any());
        recovery.recover(second);
        assertThat(lostEnable).isTrue();
        assertThat(entryState(session)).isEqualTo("OPEN");
        UUID id = UUID.randomUUID();
        assertThat(reservations.reserveOrReuse(command(session, 901, id), second, server, true))
                .isInstanceOf(PurchaseReservationResult.Held.class);
        recovery.recover(second);
        assertThat(versions.readState(second)).isEqualTo(RedisReservationVersionStore.State.ENABLED);
        assertThat(redis("HGET", "bethere:session:" + session + ":2", "quota")).isEqualTo("2");
    }

    /**
     * 真实 Redis 实例替换使已就绪但尚未开放的目标版失去连续性，只推进一次新版本。
     * @throws Exception 无法重启 Redis 或核查重开结果
     */
    @Test
    void replacesReadyVersionAfterConfirmedRedisRestart() throws Exception {
        long session = publish(3);
        var first = new SessionVersion(session, 1);
        var second = new SessionVersion(session, 2);
        var third = new SessionVersion(session, 3);
        String server = versions.serverId();
        entries.pauseForInspection(first);
        recovery.recover(first);
        doAnswer(invocation -> {
            assertThat(invocation.callRealMethod()).isEqualTo(true);
            throw new ResultUnavailableException(new IllegalStateException("暂停在目标版就绪后"));
        }).when(versions).prepareIfAbsent(eq(second), eq(server), eq(3L), any());
        await().atMost(Duration.ofSeconds(8)).until(() -> {
            recovery.recover(second);
            return versions.readState(second) == RedisReservationVersionStore.State.READY;
        });
        redis("SAVE");
        redis("SHUTDOWN", "NOSAVE");
        await().atMost(Duration.ofSeconds(12)).ignoreExceptions().until(() -> !versions.serverId().equals(server));
        recovery.recover(second);
        assertThat(entryState(session)).isEqualTo("PAUSED_FOR_INSPECTION");
        try (var workers = Executors.newVirtualThreadPerTaskExecutor()) {
            var left = workers.submit(() -> recovery.recover(second));
            var right = workers.submit(() -> recovery.recover(second));
            left.get(5, TimeUnit.SECONDS);
            right.get(5, TimeUnit.SECONDS);
        }
        assertThat(jdbc.queryForObject("SELECT reservation_version FROM ticket_session WHERE id = ?", Long.class,
                session)).isEqualTo(3L);
        await().atMost(Duration.ofSeconds(10)).until(() -> {
            recovery.recover(third);
            return versions.readState(third) == RedisReservationVersionStore.State.ENABLED;
        });
        assertThat(redis("HGET", "bethere:session:" + session + ":3", "quota")).isEqualTo("3");
    }

    /**
     * 单次零额度保留业务拒绝。确认持续异常后核查主库余额并以新版本重开。
     * @throws Exception 无法发出用户请求或读取主库与 Redis
     */
    @Test
    void rebuildsOnlyAfterRepeatedUnexplainedZeroQuota() throws Exception {
        long session = publish(3);
        var first = new SessionVersion(session, 1);
        var second = new SessionVersion(session, 2);
        redis("HSET", "bethere:session:" + session + ":1", "quota", "0");
        UUID id = UUID.randomUUID();
        assertThat(submit(session, id, "user-fixture", false).body().path("code").asString())
                .isEqualTo("NO_QUOTA_AVAILABLE");
        recovery.recover(first);
        assertThat(entryState(session)).isEqualTo("OPEN");
        await().pollDelay(Duration.ofMillis(150)).atMost(Duration.ofSeconds(5)).untilAsserted(
                () -> assertThat(submit(session, id, "user-fixture", false).body().path("code").asString())
                        .isEqualTo("NO_QUOTA_AVAILABLE"));
        recovery.recover(first);
        assertThat(entryState(session)).isEqualTo("OPEN");
        recovery.recover(first);
        assertThat(entryState(session)).isEqualTo("PAUSED_FOR_INSPECTION");
        recovery.recover(first);
        await().atMost(Duration.ofSeconds(10)).until(() -> {
            recovery.recover(second);
            return versions.readState(second) == RedisReservationVersionStore.State.ENABLED;
        });
        assertThat(redis("HGET", "bethere:session:" + session + ":2", "quota")).isEqualTo("3");
    }

    /**
     * 同实例 READY 额度与主库准备授权冲突时持久暂停，后续按新版本重建。
     * @throws Exception 无法修改隔离 Redis 或读取主库状态
     */
    @Test
    void invalidatesReadyQuotaThatDisagreesWithDurableAuthorization() throws Exception {
        long session = publish(3);
        var first = new SessionVersion(session, 1);
        var second = new SessionVersion(session, 2);
        String server = versions.serverId();
        entries.pauseForInspection(first);
        recovery.recover(first);
        doAnswer(invocation -> {
            assertThat(invocation.callRealMethod()).isEqualTo(true);
            throw new ResultUnavailableException(new IllegalStateException("停在目标版就绪后"));
        }).when(versions).prepareIfAbsent(eq(second), eq(server), eq(3L), any());
        await().atMost(Duration.ofSeconds(8)).until(() -> {
            recovery.recover(second);
            return versions.readState(second) == RedisReservationVersionStore.State.READY;
        });
        redis("HSET", "bethere:session:" + session + ":2", "quota", "1");
        recovery.recover(second);
        assertThat(entryState(session)).isEqualTo("PAUSED_FOR_INSPECTION");
        assertThat(jdbc.queryForObject("SELECT redis_server_id FROM ticket_session WHERE id = ?", String.class,
                session)).isNull();
    }

    /**
     * 主库已经开放但应用没收到确认时，后续只启用 Redis 并保留后来消耗的名额。
     * @throws Exception 无法核对主库已提交状态或实际预占
     */
    @Test
    void rechecksDatabaseAfterLostOpeningReplyBeforeEnabling() throws Exception {
        long session = publish(3);
        var first = new SessionVersion(session, 1);
        var second = new SessionVersion(session, 2);
        entries.pauseForInspection(first);
        recovery.recover(first);
        sqlProbe.on(TicketSessionMapper.class, "openPreparedVersion", operation -> {
            assertThat(operation.proceed()).isEqualTo(1);
            throw new DataAccessResourceFailureException("主库开放已提交，应用未收到回执");
        });
        try {
            await().atMost(Duration.ofSeconds(10)).until(() -> {
                recovery.recover(second);
                return "OPEN".equals(entryState(session));
            });
            assertThat(versions.readState(second)).isEqualTo(RedisReservationVersionStore.State.READY);
            assertThat(submit(session, UUID.randomUUID(), "user-fixture", false).body().path("code").asString())
                    .isEqualTo("ENTRY_NOT_READY");
            recovery.recover(second);
            assertThat(versions.readState(second)).isEqualTo(RedisReservationVersionStore.State.ENABLED);
            UUID id = UUID.randomUUID();
            assertThat(reservations.reserveOrReuse(command(session, 901, id), second, versions.serverId(), true))
                    .isInstanceOf(PurchaseReservationResult.Held.class);
            recovery.recover(second);
            assertThat(redis("HGET", "bethere:session:" + session + ":2", "quota")).isEqualTo("2");
        } finally {
            sqlProbe.clear();
        }
    }

    /**
     * 尚未准备授权时可以接续目标版；授权后的查无须复查，仍无可信版本才封住它。
     * @throws Exception 无法读取 Redis 或 MySQL 的准备边界
     */
    @Test
    void distinguishesMissingBeforeAndAfterPreparationAuthorization() throws Exception {
        long session = publish(3);
        var first = new SessionVersion(session, 1);
        var second = new SessionVersion(session, 2);
        entries.pauseForInspection(first);
        recovery.recover(first);
        recovery.recover(second);
        String server = versions.serverId();
        assertThat(jdbc.queryForObject("SELECT redis_server_id FROM ticket_session WHERE id = ?", String.class,
                session)).isEqualTo(server);
        assertThat(jdbc.queryForObject("SELECT redis_prepare_quota FROM ticket_session WHERE id = ?", Long.class,
                session)).isNull();
        assertThat(versions.readState(second)).isEqualTo(RedisReservationVersionStore.State.ABSENT);

        var interrupted = new AtomicBoolean();
        doAnswer(invocation -> {
            interrupted.set(true);
            throw new ResultUnavailableException(new IllegalStateException("授权已经提交，准备尚未发出"));
        }).when(versions).prepareIfAbsent(eq(second), eq(server), eq(3L), any());
        await().atMost(Duration.ofSeconds(8)).until(() -> {
            recovery.recover(second);
            return interrupted.get();
        });
        assertThat(jdbc.queryForObject("SELECT redis_prepare_quota FROM ticket_session WHERE id = ?", Long.class,
                session)).isEqualTo(3L);
        recovery.recover(second);
        assertThat(entryState(session)).isEqualTo("REBUILDING");
        recovery.recover(second);
        assertThat(entryState(session)).isEqualTo("PAUSED_FOR_INSPECTION");
        assertThat(versions.readState(second)).isEqualTo(RedisReservationVersionStore.State.ABSENT);
    }

    /**
     * 新版本仍可首次绑定。已经授权且就绪的版本丢失基线时，SQL 和恢复任务均禁止重新绑定。
     * @throws Exception 无法读取两库状态或执行真实购票
     */
    @Test
    void refusesToRebindAuthorizedReadyVersionAfterBaselineLoss() throws Exception {
        long session = publish(3);
        var first = new SessionVersion(session, 1);
        var second = new SessionVersion(session, 2);
        var third = new SessionVersion(session, 3);
        String server = versions.serverId();
        entries.pauseForInspection(first);
        recovery.recover(first);
        recovery.recover(second);

        var bound = sessionRows.findPurchaseEntry(session).orElseThrow();
        assertThat(bound.redisServerId()).isEqualTo(server);
        assertThat(bound.prepareQuota()).isNull();
        doAnswer(invocation -> {
            assertThat(invocation.callRealMethod()).isEqualTo(true);
            throw new ResultUnavailableException(new IllegalStateException("停在已准备、尚未开放"));
        }).when(versions).prepareIfAbsent(eq(second), eq(server), eq(3L), any());
        await().atMost(Duration.ofSeconds(8)).until(() -> {
            recovery.recover(second);
            return versions.readState(second) == RedisReservationVersionStore.State.READY;
        });

        clearBaseline(session);
        assertThat(sessionRows.findPurchaseEntry(session).orElseThrow().prepareQuota()).isEqualTo(3L);
        assertThat(sessionRows.bindRedisServer(second, server)).isZero();
        recovery.recover(second);
        var paused = sessionRows.findPurchaseEntry(session).orElseThrow();
        assertThat(paused.reservationVersion()).isEqualTo(2L);
        assertThat(paused.redisServerId()).isNull();
        assertThat(entryState(session)).isEqualTo("PAUSED_FOR_INSPECTION");
        assertThat(versions.readState(second)).isEqualTo(RedisReservationVersionStore.State.PAUSED);
        UUID id = UUID.randomUUID();
        Reply rejected = submit(session, id, "user-fixture", false);
        assertThat(rejected.status()).isEqualTo(503);
        assertThat(rejected.body().path("code").asString()).isEqualTo("ENTRY_NOT_READY");
        assertThat(queries.findForUser(901, id)).isEmpty();

        recovery.recover(second);
        await().atMost(Duration.ofSeconds(10)).until(() -> {
            recovery.recover(third);
            return versions.readState(third) == RedisReservationVersionStore.State.ENABLED;
        });
        assertThat(sessionRows.findPurchaseEntry(session).orElseThrow().reservationVersion()).isEqualTo(3L);
        assertThat(submit(session, id, "user-fixture", false).status()).isEqualTo(202);
    }

    /**
     * 在主库开放且 READY 校验完成后篡改测试 Redis 额度，实际启用脚本必须拦住两个用户的新预占。
     * @throws Exception 无法在实际启用边界注入或读取两库结果
     */
    @Test
    void revalidatesAuthorizationInsideTheEnablingScript() throws Exception {
        long session = publish(1);
        var first = new SessionVersion(session, 1);
        var second = new SessionVersion(session, 2);
        String server = versions.serverId();
        String meta = "bethere:session:" + session + ":2";
        entries.pauseForInspection(first);
        recovery.recover(first);

        var injected = new AtomicBoolean();
        doAnswer(invocation -> {
            assertThat(entryState(session)).isEqualTo("OPEN");
            assertThat(versions.readState(second)).isEqualTo(RedisReservationVersionStore.State.READY);
            assertThat(redis("HGET", meta, "quota")).isEqualTo("1");
            redis("HSET", meta, "quota", "3");
            Object enabled = invocation.callRealMethod();
            assertThat(enabled).isEqualTo(false);
            assertThat(redis("HGET", meta, "state")).isEqualTo("READY");
            injected.set(true);
            return enabled;
        }).when(versions).enableIfReady(eq(second), eq(server), eq(1L), any());
        await().atMost(Duration.ofSeconds(8)).until(() -> {
            recovery.recover(second);
            return injected.get();
        });

        assertThat(entryState(session)).isEqualTo("PAUSED_FOR_INSPECTION");
        assertThat(sessionRows.findPurchaseEntry(session).orElseThrow().redisServerId()).isNull();
        UUID firstId = UUID.randomUUID();
        UUID secondId = UUID.randomUUID();
        assertThat(submit(session, firstId, "user-fixture", false).body().path("code").asString())
                .isEqualTo("ENTRY_NOT_READY");
        assertThat(submit(session, secondId, "other-fixture", false).body().path("code").asString())
                .isEqualTo("ENTRY_NOT_READY");
        assertThat(queries.findForUser(901, firstId)).isEmpty();
        assertThat(queries.findForUser(902, secondId)).isEmpty();
        assertThat(redis("HLEN", meta + ":holders")).isEqualTo("0");
        assertThat(redis("HGET", meta, "quota")).isEqualTo("3");
    }

    /**
     * 领取截止后巡检目录缺项时，场次扫描仍发现原版异常并回收 Redis 占用，原号可用于其他场次。
     * @throws Exception 无法等待真实截止或核对两库和 HTTP
     */
    @Test
    void cleansExpiredReservationWhenItsDirectoryEntryIsMissing() throws Exception {
        long other = publish(1);
        long expired = publish(1, Duration.ofSeconds(5));
        var first = new SessionVersion(expired, 1);
        var second = new SessionVersion(expired, 2);
        String server = versions.serverId();
        String active = "bethere:active-purchases:" + server;
        String ledger = "bethere:reservation-ledger:" + server;
        String directory = "bethere:versions-with-holds:" + server;
        String meta = "bethere:session:" + expired + ":1";
        UUID id = UUID.randomUUID();
        assertThat(reserve(command(expired, 901, id))).isInstanceOf(PurchaseReservationResult.Held.class);
        Instant deadline = sessionRows.findPurchaseEntry(expired).orElseThrow().saleWindow().end();
        await().atMost(Duration.ofSeconds(8)).until(() -> !Instant.now().isBefore(deadline));
        assertThat(submit(expired, UUID.randomUUID(), "other-fixture", false).body().path("code").asString())
                .isEqualTo("OUTSIDE_PURCHASE_WINDOW");
        assertThat(redis("SREM", directory, expired + ":1")).isEqualTo("1");
        assertThat(redis("HGET", active, id.toString())).isEqualTo(expired + ":1:901");
        assertThat(redis("HGET", meta + ":holders", "901")).isEqualTo(id.toString());
        assertThat(versions.readState(first)).isEqualTo(RedisReservationVersionStore.State.UNTRUSTED);
        assertThat(submit(other, id, "user-fixture", false).body().path("code").asString())
                .isEqualTo("ENTRY_NOT_READY");

        inspection.inspectDue(Instant.now().plusSeconds(30), 64);
        assertThat(entryState(expired)).isEqualTo("OPEN");
        recovery.recover(first);
        assertThat(entryState(expired)).isEqualTo("PAUSED_FOR_INSPECTION");
        assertThat(queries.findForUser(901, id)).isEmpty();
        recovery.recover(first);
        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
            recovery.recover(second);
            assertThat(redis("HGET", active, id.toString())).isEmpty();
            assertThat(redis("HLEN", meta + ":holders")).isEqualTo("0");
        });
        assertThat(redis("HGET", ledger, "count")).isEqualTo(redis("HLEN", active));
        assertThat(entryState(expired)).isEqualTo("REBUILDING");
        assertThat(versions.readState(second)).isEqualTo(RedisReservationVersionStore.State.ABSENT);
        assertThat(submit(expired, UUID.randomUUID(), "other-fixture", false).body().path("code").asString())
                .isEqualTo("ENTRY_NOT_READY");
        assertThat(queries.findForUser(901, id)).isEmpty();

        assertThat(submit(other, id, "user-fixture", false).status()).isEqualTo(202);
        assertThat(awaitOrder(id)).isPositive();
        assertThat(queries.findForUser(901, id).orElseThrow().sessionId()).isEqualTo(other);
        assertThat(redis("HGET", ledger, "count")).isEqualTo(redis("HLEN", active));
    }

    /**
     * 场次在旧申请排清期间截止时，旧申请仍通过 MQ 锁票，场次保持截止。
     * @throws Exception 无法构造实际待处理申请或核对消息消费
     */
    @Test
    void drainsAcceptedRequestWithoutReopeningExpiredSession() throws Exception {
        long session = publish(2);
        var first = new SessionVersion(session, 1);
        var second = new SessionVersion(session, 2);
        UUID id = UUID.randomUUID();
        var held = (PurchaseReservationResult.Held) reserve(command(session, 901, id));
        assertThat(registration.accept(command(session, 901, id), held.reservation(), versions.serverId()))
                .isInstanceOf(PurchaseRegistrationService.Registered.class);
        jdbc.update("UPDATE purchase_request SET next_retry_at = next_retry_at + 3600 WHERE request_id = UNHEX(?)",
                id.toString().replace("-", ""));
        entries.pauseForInspection(first);
        recovery.recover(first);
        jdbc.update("UPDATE ticket_session SET sale_end = UNIX_TIMESTAMP() - 1 WHERE id = ?", session);
        recovery.recover(second);
        assertThat(queries.findForUser(901, id).orElseThrow().status()).isEqualTo(PurchaseStatus.PENDING);
        try (var permit = producer.tryAcquireSend(new OrderLockMessage(id)).orElseThrow()) {
            assertThat(permit.send()).isEqualTo(OrderLockProducer.SendResult.CONFIRMED);
        }
        assertThat(awaitOrder(id)).isPositive();
        recovery.recover(second);
        recovery.recover(second);
        assertThat(versions.readState(second)).isEqualTo(RedisReservationVersionStore.State.ABSENT);
        assertThat(entryState(session)).isEqualTo("REBUILDING");
        assertThat(submit(session, id, "user-fixture", false).body().path("status").asString()).isEqualTo("SUCCEEDED");
    }

    /** 联合组件测试使用的真实 SQL 同步点。 */
    @TestConfiguration(proxyBeanMethods = false)
    static class Fixtures {
        /** 由 Spring 初始化测试配置。 */
        Fixtures() {
        }

        /**
         * 注册测试专用 MyBatis 拦截器。
         * @return 可按真实 SQL 设置回执故障的探针
         */
        @Bean
        PurchaseSqlProbe deliverySqlProbe() {
            return new PurchaseSqlProbe();
        }
    }

    /**
     * 在隔离测试主库中删除当前已提交的实例基线。
     * @param session 场次主键
     */
    private void clearBaseline(long session) {
        jdbc.update("UPDATE ticket_session SET redis_server_id = NULL WHERE id = ?", session);
    }

    /**
     * 核对调用方必须保留原号的 HTTP 答复。
     * @param reply 实际 HTTP 状态和正文
     */
    private void assertUnknown(Reply reply) {
        assertThat(reply.status()).isEqualTo(503);
        assertThat(reply.body().path("code").asString()).isEqualTo("OUTCOME_UNKNOWN");
    }

    /**
     * 执行 Broker 资源维护命令。
     * @param arguments mqadmin 参数
     * @throws Exception 容器未执行主题或消费组维护命令
     */
    private static void mqAdmin(String... arguments) throws Exception {
        String[] command = new String[arguments.length + 2];
        command[0] = "sh";
        command[1] = "mqadmin";
        System.arraycopy(arguments, 0, command, 2, arguments.length);
        var result = BROKER.execInContainer(command);
        assertThat(result.getExitCode()).as(result.getStdout() + result.getStderr()).isZero();
    }

    /**
     * 执行隔离环境的 Redis 观察命令。
     * @param arguments Redis 命令及参数
     * @return Redis 的原始文本
     * @throws Exception 容器无法执行命令
     */
    private static String redis(String... arguments) throws Exception {
        String[] command = new String[arguments.length + 2];
        command[0] = "redis-cli";
        command[1] = "--raw";
        System.arraycopy(arguments, 0, command, 2, arguments.length);
        var result = REDIS.execInContainer(command);
        assertThat(result.getExitCode()).as(result.getStderr()).isZero();
        return result.getStdout().strip();
    }

    /**
     * 通过真实发布路由创建场次，等待两个中间件的首版状态达到可抢。
     * @param quantity 场次券数
     * @return 已经可以购票的场次号
     * @throws Exception 发布或开启失败
     */
    private long publish(long quantity) throws Exception {
        return publish(quantity, Duration.ofHours(1));
    }

    /**
     * 发布在指定间隔后实际到达领取截止的场次，并等待首版开放。
     * @param quantity 场次券数
     * @param untilPurchaseEnd 距场次领取截止的时间
     * @return 已成功开放的场次号
     * @throws Exception 发布或开启失败
     */
    private long publish(long quantity, Duration untilPurchaseEnd) throws Exception {
        Instant now = Instant.now();
        String body = """
                {"publishRequestNo":"%s","name":"第三批场次","priceCents":500,"totalQuantity":%d,
                 "saleWindow":{"start":"%s","end":"%s"},"admissionWindow":{"start":"%s","end":"%s"}}
                """.formatted(UUID.randomUUID(), quantity, now.minusSeconds(60), now.plus(untilPurchaseEnd),
                now.minusSeconds(60), now.plusSeconds(7200));
        Reply reply = request("POST", "/api/organizer/sessions", "organizer-fixture", body);
        assertThat(reply.status()).as(reply.body().toString()).isEqualTo(201);
        long id = reply.body().path("sessionId").longValue();
        recovery.recover(new SessionVersion(id, 1));
        await().atMost(Duration.ofSeconds(12)).until(
                () -> versions.readState(new SessionVersion(id, 1)) == RedisReservationVersionStore.State.ENABLED);
        return id;
    }

    /**
     * 创建从同一同步点调用 Redis 的操作。
     * @param gate 两个任务共享的开始屏障
     * @param command 可信归属
     * @return 可以交给并发执行器的预占任务
     */
    private Callable<PurchaseReservationResult> atGate(CyclicBarrier gate, SubmitPurchaseCommand command) {
        return () -> {
            gate.await(3, TimeUnit.SECONDS);
            return reserve(command);
        };
    }

    /**
     * 用真实实例和版本构造联合测试中已经取得的预占授权。
     * @param command 场次、用户和原号
     * @return Redis 实际预占结果
     * @throws ResultUnavailableException 测试 Redis 无法核实实例标识
     */
    private PurchaseReservationResult reserve(SubmitPurchaseCommand command) throws ResultUnavailableException {
        return reservations.reserveOrReuse(command, new SessionVersion(command.sessionId(), 1),
                versions.serverId(), true);
    }

    /**
     * 创建来自服务端的测试调用。
     * @param sessionId 请求场次
     * @param userId 可信用户
     * @param id 已生成的全局号
     * @return 测试命令
     */
    private SubmitPurchaseCommand command(long sessionId, long userId, UUID id) {
        return new SubmitPurchaseCommand(userId, sessionId, id, Instant.now(), false);
    }

    /**
     * 读取场次的持久化开放状态。
     * @param sessionId 场次 ID
     * @return MySQL 已提交的状态
     */
    private String entryState(long sessionId) {
        return jdbc.queryForObject("SELECT entry_state FROM ticket_session WHERE id = ?", String.class, sessionId);
    }

    /**
     * 等待实际 Broker 消费后通过 HTTP 查询原券。
     * @param id 原申请号
     * @return MySQL 已发出的票号
     * @throws Exception 客户端读取失败
     */
    private long awaitOrder(UUID id) throws Exception {
        await().atMost(Duration.ofSeconds(35)).untilAsserted(
                () -> assertThat(
                        jdbc.queryForObject("SELECT COUNT(*) FROM ticket_order WHERE purchase_request_id=UNHEX(?)",
                                Long.class, id.toString().replace("-", "")))
                        .isEqualTo(1));
        return jdbc.queryForObject("SELECT id FROM ticket_order WHERE purchase_request_id=UNHEX(?)", Long.class,
                id.toString().replace("-", ""));
    }

    /**
     * 向正常 HTTP 入口提交或核实一个原号。
     * @param sessionId 请求场次
     * @param id 原申请号
     * @param token 已有的开发测试凭据
     * @param verify 为真时只核实已有预占
     * @return HTTP 答复
     * @throws Exception HTTP 调用失败
     */
    private Reply submit(long sessionId, UUID id, String token, boolean verify) throws Exception {
        return request("POST", "/api/sessions/" + sessionId + "/purchase-requests", token,
                "{\"requestId\":\"" + id + "\",\"verifyExistingReservation\":" + verify + "}");
    }

    /**
     * 向已启动的 Spring 应用发送本地 HTTP 请求。
     * @param method HTTP 方法
     * @param path 路由
     * @param token 测试身份
     * @param body 请求正文
     * @return 状态、缓存字段和解析后的响应对象
     * @throws Exception HTTP 或正文读取失败
     */
    private Reply request(String method, String path, String token, String body) throws Exception {
        return request(method, path, token, body, "");
    }

    /**
     * 在原黑盒调用里显式指定签名凭证。
     * @param method 请求方法
     * @param path 请求路径
     * @param token 调用身份
     * @param body 请求正文
     * @param receipt 受理凭证或空字符串
     * @return 含签名头和正文的结果
     * @throws Exception 无法发送、解析或读取响应
     */
    private Reply request(String method, String path, String token, String body, String receipt) throws Exception {
        HttpRequest request = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + path))
                .header(PurchaseHandoff.RECEIPT, receipt).header("Authorization", "Bearer " + token)
                .header("Content-Type", "application/json")
                .timeout(Duration.ofSeconds(8))
                .method(method,
                        body.isEmpty() ? HttpRequest.BodyPublishers.noBody()
                                : HttpRequest.BodyPublishers.ofString(body))
                .build();
        var reply = http.send(request, HttpResponse.BodyHandlers.ofString());
        return new Reply(reply.statusCode(), reply.headers().firstValue("cache-control").orElse(""),
                json.readTree(reply.body()), reply.headers().firstValue(PurchaseHandoff.RECEIPT).orElse(""));
    }

    /**
     * 一个黑盒 HTTP 回执。
     * @param status HTTP 状态
     * @param cacheControl 缓存控制头
     * @param body 解码后的业务正文
     * @param receipt 签名受理凭证，无凭证为空串
     */
    private record Reply(int status, String cacheControl, JsonNode body, String receipt) {
    }
}
