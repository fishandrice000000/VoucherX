package com.bethere.purchase;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

import java.sql.Connection;
import java.sql.DriverManager;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Locale;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.context.properties.bind.Bindable;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.core.env.Environment;
import org.springframework.jdbc.core.JdbcTemplate;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mysql.MySQLContainer;

import com.bethere.BeThereApplication;
import com.bethere.session.SessionConfiguration;
import com.bethere.session.SessionPublicationService;
import com.bethere.session.TicketSessionMapper;
import com.bethere.session.PublishSessionCommand;
import com.bethere.session.PublishSessionResult.Published;
import com.bethere.session.TimeWindow;
import com.bethere.purchase.PurchaseRegistrationService.Acceptance;
import com.bethere.purchase.PurchaseRegistrationService.Problem;
import com.bethere.purchase.PurchaseRegistrationService.Registered;
import com.bethere.common.ResultUnavailableException;
import java.math.BigDecimal;
import com.bethere.order.TicketOrderMapper;
import com.bethere.observation.PurchaseProcessingMetrics;
import com.bethere.reservation.PurchaseReservation;
import com.bethere.testing.TransactionTestDataSource;
import com.bethere.testing.TransactionTestDataSource.Fault;
import com.zaxxer.hikari.HikariDataSource;

/**
 * 在真实主库验证升级、受理数据与状态查回。每个测试使用独立的场次及申请数据。
 */
@SpringBootTest(classes = { BeThereApplication.class,
        PurchaseProcessingIT.Fixtures.class }, webEnvironment = SpringBootTest.WebEnvironment.NONE)
@Testcontainers
final class PurchaseProcessingIT {

    /** MySQL 受理夹具中模拟由 Lua 核实的实例基线。 */
    private static final String REDIS_SERVER_ID = "1".repeat(40);

    /** Spring 启动前先把此 MySQL 容器迁移到 V1，以便验证现有发布数据可升级。 */
    @Container
    private static final MySQLContainer MYSQL = new MySQLContainer("mysql:8.0")
            .withDatabaseName("bethere_batch2");

    /** V1 库中已经发布的场次编号。 */
    private static final long V1_SESSION = 9001;

    /** 测试主办方编号。 */
    private static final long ORGANIZER = 1001;

    /** 在测试期间覆盖准入窗口的开始时刻。 */
    private static final Instant WINDOW_START = Instant.parse("2020-01-01T00:00:00Z");

    /** V1 夹具场次的固定截止时刻。 */
    private static final Instant WINDOW_END = Instant.parse("2100-01-01T00:00:00Z");

    /** 用纳秒精度核对入口到达时刻的主库往返。 */
    private static final Instant ARRIVED_AT = Instant.parse("2026-01-01T00:00:00.000000123Z");

    /** 为夹具写入和主库校验独立取得连接。 */
    @Autowired
    private JdbcTemplate jdbc;

    /** 读取并验证当前库迁移状态。 */
    @Autowired
    private Flyway flyway;

    /** 复查 V1 发布号与场次配置。 */
    @Autowired
    private SessionPublicationService publications;

    /** 通过正式 Mapper 读写申请。 */
    @Autowired
    private PurchaseRequestMapper requests;

    /** 通过正式 Mapper 读写来源券。 */
    @Autowired
    private TicketOrderMapper tickets;

    /** 待验收的原号读取服务。 */
    @Autowired
    private PurchaseQueryService queries;

    /** 执行场次验证和申请写入的受理服务。 */
    @Autowired
    private MySqlPurchaseRegistrationService registration;

    /** 按生效模式拦截受理实际执行的插入语句。 */
    @Autowired
    private RegistrationSettings settings;

    /** 交付配置中的初始补发和行锁等待设置。 */
    @Autowired
    private PurchaseProcessingProperties properties;

    /** 核对首次提交和重放计数的观察接口。 */
    @Autowired
    private PurchaseProcessingMetrics metrics;

    /** 在真实事务结束和下次读库的边界注入故障。 */
    @Autowired
    private TransactionTestDataSource dataSource;

    /** 在实际持锁期间为竞争事务设置同步点。 */
    @Autowired
    private PurchaseSqlProbe probe;

    /**
     * 创建 Spring 注入的 MySQL 测试实例。
     */
    PurchaseProcessingIT() {
    }

    /**
     * 清除上一个用例的申请、券和附加场次。保留升级用的 V1 场次和原桶。
     */
    @BeforeEach
    void resetData() {
        dataSource.faultOnNextTransaction(null);
        probe.clear();
        jdbc.update("DELETE FROM ticket_order");
        jdbc.update("DELETE FROM purchase_request");
        jdbc.update("DELETE FROM inventory_bucket WHERE session_id <> ?", V1_SESSION);
        jdbc.update("DELETE FROM ticket_session WHERE id <> ?", V1_SESSION);
        jdbc.update("DELETE FROM audience_account");
        jdbc.update("INSERT INTO audience_account (id, nickname) VALUES (100, '小李'), (101, '小吴'), (102, '小周')");
    }

    /**
     * 验证 V1 已发布的数据升级后仍可查回，重跑迁移保留原场次及每桶初值。
     */
    @Test
    void upgradesPublishedV1SessionAndReplaysIt() {
        assertThat(flyway.migrate().migrationsExecuted).isZero();
        assertThat(jdbc.queryForList(
                "SELECT version FROM flyway_schema_history WHERE success = TRUE ORDER BY installed_rank",
                String.class)).startsWith("1", "2");
        var configuration = new SessionConfiguration("升级前场次", 500, 10, 3,
                new TimeWindow(WINDOW_START, WINDOW_END), new TimeWindow(WINDOW_START, WINDOW_END));
        assertThat(publications.publish(new PublishSessionCommand(ORGANIZER, "P1", configuration, ARRIVED_AT)))
                .isEqualTo(new Published(V1_SESSION, false));
        assertThat(jdbc.queryForList(
                "SELECT remaining_quantity FROM inventory_bucket WHERE session_id = ? ORDER BY bucket_no", Long.class,
                V1_SESSION)).containsExactly(4L, 3L, 3L);
    }

    /**
     * 读回待处理、已失败、已关闭及已成功的申请，验证按身份和场次隔离。
     *
     * @throws Exception 原号查询出现非预期的依赖错误
     */
    @Test
    void readsFourStatesAndIsolatesRequestOwnership() throws Exception {
        PurchaseReservation pending = reservation(V1_SESSION, 100);
        PurchaseReservation failed = reservation(V1_SESSION, 100);
        PurchaseReservation succeeded = reservation(V1_SESSION, 100);
        PurchaseReservation closed = reservation(V1_SESSION, 100);
        Duration delay = Duration.ofSeconds(5).plusNanos(121);
        requests.insertPending(pending, ARRIVED_AT, delay);
        requests.insertPending(failed, ARRIVED_AT, delay);
        requests.insertPending(succeeded, ARRIVED_AT, delay);
        tickets.insertIfPayable(808, succeeded, 0, BigDecimal.valueOf(600));
        requests.markSucceeded(succeeded.requestId());
        requests.markFailed(failed.requestId(), PurchaseFailureReason.SOLD_OUT, null);
        insertClosed(closed);

        PurchaseRequest row = requests.findById(pending.requestId()).orElseThrow();
        assertThat(row.reservation()).isEqualTo(pending);
        assertThat(row.arrivedAt()).isEqualTo(ARRIVED_AT);
        assertThat(row.nextRetryAt()).isEqualTo(row.acceptedAt().plus(delay));
        assertThat(queries.findForUser(100, pending.requestId()).orElseThrow())
                .isEqualTo(
                        new PurchaseDetails(pending.requestId(), V1_SESSION, PurchaseStatus.PENDING, null, null, null));
        assertThat(queries.findForUser(100, failed.requestId()).orElseThrow().failureReason())
                .isEqualTo(PurchaseFailureReason.SOLD_OUT);
        assertThat(queries.findForUser(100, failed.requestId()).orElseThrow().message()).isEqualTo("暂时没有余票");
        assertThat(queries.findForUser(100, closed.requestId()).orElseThrow().status())
                .isEqualTo(PurchaseStatus.CLOSED);
        assertThat(requests.findById(closed.requestId()).orElseThrow().acceptedAt()).isNull();
        assertThat(queries.findForUser(100, succeeded.requestId()).orElseThrow().order().id()).isEqualTo(808);
        assertThat(queries.findForUser(101, succeeded.requestId())).isEmpty();
        assertThat(queries.findForSubmission(100, V1_SESSION, UUID.randomUUID())).isEmpty();
        assertThatThrownBy(() -> queries.findForSubmission(101, V1_SESSION, pending.requestId()))
                .isInstanceOf(PurchaseRequestConflictException.class);
        assertThatThrownBy(() -> queries.findForSubmission(100, V1_SESSION + 1, pending.requestId()))
                .isInstanceOf(PurchaseRequestConflictException.class);
    }

    /**
     * 成功申请的来源券缺失或归属错位时，查询报告主库事实无法核实。
     */
    @Test
    void cannotVerifySuccessfulRequestWithoutMatchingTicket() {
        PurchaseReservation request = reservation(V1_SESSION, 100);
        requests.insertPending(request, ARRIVED_AT, Duration.ofSeconds(5));
        requests.markSucceeded(request.requestId());

        assertThatThrownBy(() -> queries.findForUser(100, request.requestId()))
                .isInstanceOf(ResultUnavailableException.class);
        tickets.insertIfPayable(809, new PurchaseReservation(V1_SESSION, 1, 101, request.requestId()), 0,
                BigDecimal.valueOf(600));
        assertThatThrownBy(() -> queries.findForSubmission(100, V1_SESSION, request.requestId()))
                .isInstanceOf(ResultUnavailableException.class);
    }

    /**
     * 用持久的原号验证补发只更新下次检查时间，保持受理起点。
     */
    @Test
    void updatesDueTimeWithoutChangingAcceptanceTime() {
        PurchaseReservation request = reservation(V1_SESSION, 100);
        requests.insertPending(request, ARRIVED_AT, Duration.ofNanos(1));
        PurchaseRequest before = requests.findById(request.requestId()).orElseThrow();

        assertThat(requests.findDue(5)).containsExactly(request.requestId());
        assertThat(requests.postponeIfDue(request.requestId(), Duration.ofSeconds(30))).isEqualTo(1);
        assertThat(requests.postponeIfDue(request.requestId(), Duration.ofSeconds(30))).isZero();
        PurchaseRequest postponed = requests.findById(request.requestId()).orElseThrow();
        assertThat(postponed.acceptedAt()).isEqualTo(before.acceptedAt());
        assertThat(postponed.nextRetryAt()).isAfter(before.nextRetryAt());
        assertThat(requests.findDue(5)).isEmpty();

        requests.markFailed(request.requestId(), PurchaseFailureReason.SOLD_OUT, null);
        PurchaseRequest terminal = requests.findById(request.requestId()).orElseThrow();
        assertThat(terminal.acceptedAt()).isEqualTo(before.acceptedAt());
        assertThat(terminal.nextRetryAt()).isNull();
        assertThat(terminal.completedAt()).isNotNull();
    }

    /** 跨场次三笔只执行一次插入，同场只取一次共享锁，原号与补发时间不变。 */
    @Test
    void insertsSeveralRequestsWithOneStatement() {
        long first = publishOpen(3, 1, WINDOW_END);
        long second = publishOpen(3, 1, WINDOW_END);
        var a = reservation(second, 100);
        var b = reservation(first, 101);
        var c = reservation(second, 102);
        var locks = new java.util.ArrayList<Long>();
        var writes = new java.util.concurrent.atomic.AtomicInteger();
        probe.on(TicketSessionMapper.class, "findForShare", operation -> {
            Object params = operation.getArgs()[1];
            locks.add((Long) (params instanceof java.util.Map<?, ?> map ? map.get("param1") : params));
            return operation.proceed();
        });
        probe.on(PurchaseRequestMapper.class, "insertPendingBatch", operation -> {
            writes.incrementAndGet();
            return operation.proceed();
        });
        assertThat(registration.registerBatch(List.of(item(a), item(b), item(c))))
                .containsExactly(registered(a, true), registered(b, true), registered(c, true));
        assertThat(locks).containsExactly(first, second);
        assertThat(writes.get()).isOne();
        for (var reservation : List.of(a, b, c)) {
            var row = requests.findById(reservation.requestId()).orElseThrow();
            assertThat(row.reservation()).isEqualTo(reservation);
            assertThat(row.arrivedAt()).isEqualTo(ARRIVED_AT);
            assertThat(row.nextRetryAt()).isEqualTo(row.acceptedAt().plus(properties.firstCheckDelay()));
        }
    }

    /** 重复键整批回滚再逐笔处理，过期实例的凭据也不能影响同批有效申请。 */
    @Test
    void isolatesDuplicateAndStaleRows() {
        long session = publishOpen(3, 1, WINDOW_END);
        var a = reservation(session, 100);
        var b = reservation(session, 101);
        var c = reservation(session, 102);
        assertThat(registration.registerBatch(List.of(item(a), item(a), item(b))))
                .containsExactly(registered(a, true), registered(a, false), registered(b, true));
        var stale = new RegistrationQueue.Item(item(c).command(), c, "stale", System.nanoTime());
        assertThat(registration.registerBatch(List.of(item(a), stale)))
                .containsExactly(registered(a, false), Problem.RESERVATION_UNVERIFIED);
        assertThat(requests.findById(c.requestId())).isEmpty();
        assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM purchase_request", Integer.class)).isEqualTo(2);
    }

    /** 同一多行写入的提交回执丢失时，所有申请共同提交或共同回滚，后续只能按原号确认。 */
    @Test
    void resolvesLostBatchCommitWithoutBlindRetry() {
        long session = publishOpen(3, 1, WINDOW_END);
        var a = reservation(session, 100);
        var b = reservation(session, 101);
        var batch = List.of(item(a), item(b));
        dataSource.faultOnNextTransaction(Fault.ROLLED_BACK_WITHOUT_ACK);
        assertThat(registration.registerBatch(batch)).containsExactly(Problem.OUTCOME_UNKNOWN, Problem.OUTCOME_UNKNOWN);
        assertThat(requests.findById(a.requestId())).isEmpty();
        assertThat(requests.findById(b.requestId())).isEmpty();
        dataSource.faultOnNextTransaction(Fault.COMMITTED_WITHOUT_ACK);
        assertThat(registration.registerBatch(batch)).containsExactly(Problem.OUTCOME_UNKNOWN, Problem.OUTCOME_UNKNOWN);
        assertThat(accept(a, ARRIVED_AT)).isEqualTo(registered(a, false));
        assertThat(accept(b, ARRIVED_AT)).isEqualTo(registered(b, false));
    }

    /**
     * 以原始预占和固定到达时间构造一笔经过身份核验的登记。
     * @param reservation 由测试场次和用户创建的可信预占
     * @return 可参与合批的登记凭据
     */
    private RegistrationQueue.Item item(PurchaseReservation reservation) {
        var command = new SubmitPurchaseCommand(reservation.userId(), reservation.sessionId(),
                reservation.requestId(), ARRIVED_AT, false);
        return new RegistrationQueue.Item(command, reservation, REDIS_SERVER_ID, System.nanoTime());
    }

    /**
     * 并发登记同一号，确认只有一个写入首次受理，另一方查回同一份记录。
     *
     * @throws Exception 两个独立事务未在测试时限内答复
     */
    @Test
    void registersConcurrentCopiesOnceAndReplaysAfterVersionChanges() throws Exception {
        long sessionId = publishOpen(10, 3, WINDOW_END);
        PurchaseReservation request = reservation(sessionId, 100);
        PurchaseProcessingMetrics.Totals before = metrics.totals();

        List<Acceptance> replies = race(() -> accept(request, ARRIVED_AT), () -> accept(request, ARRIVED_AT));
        assertThat(replies).containsExactlyInAnyOrder(registered(request, true), registered(request, false));
        PurchaseRequest original = requests.findById(request.requestId()).orElseThrow();
        assertThat(original.nextRetryAt()).isEqualTo(original.acceptedAt().plus(properties.firstCheckDelay()));
        assertThat(original.completedAt()).isNull();
        assertThat(tickets.findByPurchaseRequest(request.requestId())).isEmpty();
        assertThat(jdbc.queryForObject("SELECT SUM(remaining_quantity) FROM inventory_bucket WHERE session_id = ?",
                Long.class, sessionId)).isEqualTo(10);
        assertThat(metrics.totals().firstAcceptances() - before.firstAcceptances()).isEqualTo(1);
        assertThat(metrics.totals().acceptanceReplays() - before.acceptanceReplays()).isEqualTo(1);

        jdbc.update("UPDATE ticket_session SET entry_state = 'REBUILDING', reservation_version = 2 WHERE id = ?",
                sessionId);
        assertThat(accept(request, WINDOW_END)).isEqualTo(registered(request, false));
        assertThat(requests.findById(request.requestId())).contains(original);
    }

    /**
     * 原占用可在同版可信暂停期间受理。领取截止前的入口时间仍可登记，永久关闭号始终查回关闭。
     */
    @Test
    void enforcesEntryAndArrivalWhileReplayingClosedAndConflict() {
        Instant purchaseEnd = Instant.parse("2026-02-01T00:00:00Z");
        long sessionId = publishOpen(2, 1, purchaseEnd);
        PurchaseReservation request = reservation(sessionId, 100);
        assertThat(accept(request, purchaseEnd)).isEqualTo(Problem.OUTSIDE_PURCHASE_WINDOW);
        assertThat(accept(request, WINDOW_START.minusNanos(1))).isEqualTo(Problem.OUTSIDE_PURCHASE_WINDOW);

        jdbc.update("UPDATE ticket_session SET entry_state = 'PAUSED_FOR_INSPECTION' WHERE id = ?", sessionId);
        var pausedHold = reservation(sessionId, 102);
        assertThat(accept(pausedHold, ARRIVED_AT)).isEqualTo(registered(pausedHold, true));
        jdbc.update("UPDATE ticket_session SET entry_state = 'OPEN', reservation_version = 2 WHERE id = ?",
                sessionId);
        assertThat(accept(request, ARRIVED_AT)).isEqualTo(Problem.ENTRY_CHANGED);
        jdbc.update("UPDATE ticket_session SET reservation_version = 1 WHERE id = ?", sessionId);
        assertThat(accept(request, purchaseEnd.minusNanos(1))).isEqualTo(registered(request, true));

        PurchaseReservation closed = reservation(sessionId, 101);
        insertClosed(closed);
        assertThat(accept(closed, ARRIVED_AT)).isEqualTo(new Registered(
                new PurchaseDetails(closed.requestId(), sessionId, PurchaseStatus.CLOSED, null, null, null), false));
        assertThat(accept(new PurchaseReservation(sessionId, 1, 102, closed.requestId()), ARRIVED_AT))
                .isEqualTo(Problem.REQUEST_CONFLICT);
        assertThat(registration.accept(new SubmitPurchaseCommand(102, sessionId, closed.requestId(), ARRIVED_AT, true),
                closed, REDIS_SERVER_ID)).isEqualTo(Problem.REQUEST_CONFLICT);
    }

    /**
     * 场次更新持锁在先时，旧预占等待至换版提交后读取到新版本，无法登记。
     *
     * @throws Exception 等待语句或受理结果超时
     */
    @Test
    void waitsForVersionChangeAndRejectsOldReservation() throws Exception {
        long sessionId = publishOpen(2, 1, WINDOW_END);
        PurchaseReservation request = reservation(sessionId, 100);
        try (var workers = Executors.newVirtualThreadPerTaskExecutor(); Connection holder = independentConnection()) {
            holder.setAutoCommit(false);
            try (var statement = holder.prepareStatement(
                    "UPDATE ticket_session SET entry_state = 'REBUILDING', reservation_version = 2 WHERE id = ?")) {
                statement.setLong(1, sessionId);
                assertThat(statement.executeUpdate()).isEqualTo(1);
            }
            Future<Acceptance> pending = workers.submit(() -> accept(request, ARRIVED_AT));
            awaitStatement("ticket_session", "for share");
            holder.commit();
            assertThat(pending.get(8, TimeUnit.SECONDS)).isEqualTo(Problem.ENTRY_CHANGED);
        }
        assertThat(requests.findById(request.requestId())).isEmpty();
    }

    /**
     * 受理先取得共享锁时，换版写入等到该次申请以原版本提交。
     *
     * @throws Exception 共享锁同步或并发事务等待超出测试时限
     */
    @Test
    void holdsSessionShareLockThroughAcceptanceCommit() throws Exception {
        long sessionId = publishOpen(2, 1, WINDOW_END);
        PurchaseReservation request = reservation(sessionId, 100);
        CountDownLatch readyToInsert = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        probe.on(PurchaseRequestMapper.class, settings.mode() == RegistrationSettings.Mode.ADAPTIVE
                ? "insertPendingBatch"
                : "insertPending", operation -> {
                    readyToInsert.countDown();
                    assertThat(release.await(8, TimeUnit.SECONDS)).isTrue();
                    return operation.proceed();
                });
        try (var workers = Executors.newVirtualThreadPerTaskExecutor()) {
            Future<Acceptance> pending = workers.submit(() -> accept(request, ARRIVED_AT));
            assertThat(readyToInsert.await(4, TimeUnit.SECONDS)).isTrue();
            Future<Integer> version = workers.submit(() -> jdbc.update(
                    "UPDATE ticket_session SET entry_state = 'REBUILDING', reservation_version = 2 WHERE id = ?",
                    sessionId));
            try {
                awaitStatement("update ticket_session", "reservation_version = 2");
                assertThat(version.isDone()).isFalse();
                assertThat(requests.findById(request.requestId())).isEmpty();
            } finally {
                release.countDown();
            }
            assertThat(pending.get(8, TimeUnit.SECONDS)).isEqualTo(registered(request, true));
            assertThat(version.get(8, TimeUnit.SECONDS)).isEqualTo(1);
        }
        assertThat(requests.findById(request.requestId()).orElseThrow().reservation()).isEqualTo(request);
    }

    /**
     * 败方实际回滚后独立复查不能借连接，仍可在恢复后查回原记录。
     */
    @Test
    void reportsUnavailableWhenDuplicateAcceptanceCannotReadWinner() {
        long sessionId = publishOpen(2, 1, WINDOW_END);
        PurchaseReservation request = reservation(sessionId, 100);
        assertThat(accept(request, ARRIVED_AT)).isEqualTo(registered(request, true));
        PurchaseRequest before = requests.findById(request.requestId()).orElseThrow();
        dataSource.faultOnNextTransaction(Fault.REPLAY_BORROW_UNAVAILABLE);
        assertThat(accept(request, ARRIVED_AT)).isEqualTo(Problem.UNAVAILABLE);
        assertThat(accept(request, ARRIVED_AT)).isEqualTo(registered(request, false));
        assertThat(requests.findById(request.requestId())).contains(before);
    }

    /**
     * 将真实提交和真实回滚呈现为同样的提交确认丢失，验证原号后续读到各自事实。
     *
     * @throws Exception 发生非预期的主库查询故障
     */
    @Test
    void resolvesBothActualOutcomesAfterLostAcceptanceConfirmation() throws Exception {
        long sessionId = publishOpen(2, 1, WINDOW_END);
        PurchaseReservation committed = reservation(sessionId, 100);
        PurchaseReservation rolledBack = reservation(sessionId, 101);

        dataSource.faultOnNextTransaction(Fault.COMMITTED_WITHOUT_ACK);
        assertThat(accept(committed, ARRIVED_AT)).isEqualTo(Problem.OUTCOME_UNKNOWN);
        assertThat(queries.findForUser(100, committed.requestId()).orElseThrow().status())
                .isEqualTo(PurchaseStatus.PENDING);
        assertThat(accept(committed, ARRIVED_AT)).isEqualTo(registered(committed, false));

        dataSource.faultOnNextTransaction(Fault.ROLLED_BACK_WITHOUT_ACK);
        assertThat(accept(rolledBack, ARRIVED_AT)).isEqualTo(Problem.OUTCOME_UNKNOWN);
        assertThat(queries.findForUser(101, rolledBack.requestId())).isEmpty();
        assertThat(accept(rolledBack, ARRIVED_AT)).isEqualTo(registered(rolledBack, true));
    }

    /**
     * 在真实 MySQL 等待同号写入提交或回滚，确认竞争者复用胜者或自己首次登记。
     * @throws Exception 竞争同步点或独立连接无法读取事实
     */
    @Test
    void replaysCommittedCompetitorAndRegistersAfterItsRollback() throws Exception {
        for (boolean rollbackFirstAcceptance : List.of(false, true)) {
            long sessionId = publishOpen(2, 1, WINDOW_END);
            PurchaseReservation request = reservation(sessionId, 100);
            try (var workers = Executors.newVirtualThreadPerTaskExecutor();
                    Connection holder = independentConnection()) {
                holder.setAutoCommit(false);
                try (var statement = holder.prepareStatement("""
                        INSERT INTO purchase_request
                        (request_id, session_id, account_id, reservation_version, status,
                         arrived_at, accepted_at, next_retry_at)
                        VALUES (UNHEX(?), ?, 100, 1, 'PENDING', 1, 2, 3)
                        """)) {
                    statement.setString(1, request.requestId().toString().replace("-", ""));
                    statement.setLong(2, sessionId);
                    assertThat(statement.executeUpdate()).isEqualTo(1);
                }
                var competing = workers.submit(() -> accept(request, ARRIVED_AT));
                awaitStatement("insert into purchase_request", "pending");
                assertThat(competing.isDone()).isFalse();
                if (rollbackFirstAcceptance) {
                    holder.rollback();
                } else {
                    holder.commit();
                }
                assertThat(competing.get(8, TimeUnit.SECONDS)).isEqualTo(registered(request, rollbackFirstAcceptance));
                assertThat(requests.findById(request.requestId()).orElseThrow().status())
                        .isEqualTo(PurchaseStatus.PENDING);
            }
        }

    }

    /**
     * 数据源无法读取时，按号查询和受理各自保有明确的临时失败路径。
     */
    @Test
    void keepsUnavailableDistinctFromMissingPurchase() {
        PurchaseReservation request = reservation(V1_SESSION, 100);
        dataSource.faultOnNextTransaction(Fault.BORROW_UNAVAILABLE);
        assertThatThrownBy(() -> queries.findForUser(100, request.requestId()))
                .isInstanceOf(ResultUnavailableException.class);

        dataSource.faultOnNextTransaction(Fault.BORROW_UNAVAILABLE);
        assertThat(accept(request, ARRIVED_AT)).isEqualTo(Problem.UNAVAILABLE);
        assertThat(requests.findById(request.requestId())).isEmpty();
        assertThat(jdbc.queryForObject("SELECT @@session.innodb_lock_wait_timeout", Integer.class))
                .isEqualTo(properties.lockWaitSeconds());
    }

    /**
     * 用第一批发布建立完整的场次和库存，再在夹具中打开首版入口。
     *
     * @param quantity 总发行量
     * @param bucketCount 分片数
     * @param end 本用例的购票和入场截止
     * @return 主库新发布的场次 ID
     */
    private long publishOpen(long quantity, int bucketCount, Instant end) {
        return publishOpen(quantity, bucketCount, new TimeWindow(WINDOW_START, end), new TimeWindow(WINDOW_START, end));
    }

    /**
     * 用第一批发布创建指定两个窗口的场次，并在夹具中将其置为同版开放。
     *
     * @param quantity 总发行量
     * @param bucketCount 分片数
     * @param saleWindow 售票窗口
     * @param admissionWindow 入场窗口
     * @return 场次及完整库存完成持久化后的编号
     */
    private long publishOpen(long quantity, int bucketCount, TimeWindow saleWindow, TimeWindow admissionWindow) {
        var configuration = new SessionConfiguration("测试场次", 500, quantity, bucketCount, saleWindow, admissionWindow);
        Published published = (Published) publications.publish(new PublishSessionCommand(ORGANIZER,
                UUID.randomUUID().toString(), configuration, ARRIVED_AT));
        jdbc.update("UPDATE ticket_session SET entry_state = 'OPEN', redis_server_id = ? WHERE id = ?",
                REDIS_SERVER_ID, published.sessionId());
        return published.sessionId();
    }

    /**
     * 按测试预占归属组装并执行一次真实登记。
     *
     * @param reservation 场次版本、账号与全局原号
     * @param arrivedAt 服务端本次到达时刻
     * @return MySQL 受理服务给出的结果
     */
    private Acceptance accept(PurchaseReservation reservation, Instant arrivedAt) {
        return registration.accept(new SubmitPurchaseCommand(reservation.userId(), reservation.sessionId(),
                reservation.requestId(), arrivedAt, false), reservation, REDIS_SERVER_ID);
    }

    /**
     * 构造本用例预期的已登记待处理结果。
     *
     * @param reservation 期望返回的申请归属
     * @param first 预期是否为本次首次提交
     * @return 可与服务结果直接比较的受理记录
     */
    private Registered registered(PurchaseReservation reservation, boolean first) {
        return new Registered(
                new PurchaseDetails(reservation.requestId(), reservation.sessionId(), PurchaseStatus.PENDING,
                        null, null, null),
                first);
    }

    /**
     * 用启动栅栏让两个调用在各自的事务内同时竞争。
     *
     * @param <T> 两个调用的返回类型
     * @param first 第一个并发调用
     * @param second 第二个并发调用
     * @return 按发起次序返回的两次结果
     * @throws Exception 同步超时或任一调用失败
     */
    private <T> List<T> race(Callable<T> first, Callable<T> second) throws Exception {
        CyclicBarrier start = new CyclicBarrier(2);
        try (var workers = Executors.newVirtualThreadPerTaskExecutor()) {
            Future<T> a = workers.submit(() -> {
                start.await(4, TimeUnit.SECONDS);
                return first.call();
            });
            Future<T> b = workers.submit(() -> {
                start.await(4, TimeUnit.SECONDS);
                return second.call();
            });
            return List.of(a.get(12, TimeUnit.SECONDS), b.get(12, TimeUnit.SECONDS));
        }
    }

    /**
     * 使用与应用相同的数据库账号创建独立会话，供测试实际控制行锁的持有期。
     *
     * @return 调用方负责释放的独立会话
     * @throws java.sql.SQLException 无法连接隔离测试库
     */
    private Connection independentConnection() throws java.sql.SQLException {
        return DriverManager.getConnection(MYSQL.getJdbcUrl(), MYSQL.getUsername(), MYSQL.getPassword());
    }

    /**
     * 等到真实 MySQL 会话正在执行包含给定片段的语句。
     *
     * @param first 识别目标语句的首个片段，小写
     * @param second 识别目标语句的另一片段，小写
     */
    private void awaitStatement(String first, String second) {
        await().atMost(Duration.ofSeconds(3)).until(() -> jdbc.queryForList(
                "SELECT INFO FROM information_schema.processlist WHERE ID <> CONNECTION_ID() AND DB = DATABASE() AND INFO IS NOT NULL",
                String.class).stream().map(sql -> sql.toLowerCase(Locale.ROOT))
                .anyMatch(sql -> sql.contains(first) && sql.contains(second)));
    }

    /**
     * 创建指定场次及用户的测试预占。数据库验证仍使用生产 Mapper 和事务。
     *
     * @param sessionId 测试场次编号
     * @param userId 测试用户编号
     * @return 第 1 版场次上的新申请预占
     */
    private PurchaseReservation reservation(long sessionId, long userId) {
        return new PurchaseReservation(sessionId, 1, userId, UUID.randomUUID());
    }

    /**
     * 预置已永久关闭的历史申请，供本批验证查回。
     *
     * @param reservation 关闭行要保留的原预占
     */
    private void insertClosed(PurchaseReservation reservation) {
        jdbc.update("""
                INSERT INTO purchase_request
                  (request_id, session_id, account_id, reservation_version, status, completed_at)
                VALUES (UUID_TO_BIN(?), ?, ?, ?, 'CLOSED', UNIX_TIMESTAMP())
                """, reservation.requestId().toString(), reservation.sessionId(), reservation.userId(),
                reservation.reservationVersion());
    }

    /**
     * 创建真实普通池，并在应用自动迁移前建立一套 V1 发布事实。
     */
    @TestConfiguration(proxyBeanMethods = false)
    static class Fixtures {

        /**
         * 由 Spring 加载该组 MySQL 夹具。
         */
        Fixtures() {
        }

        /**
         * 通过 Flyway 正常安装 V1，再按 V1 数据契约预置 P1，供应用启动执行 V2。
         *
         * @param environment 为连接池绑定项目中的锁等待配置
         * @return 支持真实事务故障注入的隔离数据源
         */
        @Bean
        TransactionTestDataSource testDataSource(Environment environment) {
            HikariDataSource pool = new HikariDataSource();
            pool.setJdbcUrl(MYSQL.getJdbcUrl());
            pool.setUsername(MYSQL.getUsername());
            pool.setPassword(MYSQL.getPassword());
            Binder.get(environment).bind("spring.datasource.hikari", Bindable.ofInstance(pool));
            Flyway.configure().dataSource(pool).target("1").load().migrate();
            JdbcTemplate jdbc = new JdbcTemplate(pool);
            jdbc.update("INSERT INTO organizer (id, name) VALUES (?, '南门奶茶店')", ORGANIZER);
            jdbc.update("""
                    INSERT INTO ticket_session
                      (id, organizer_id, publish_request_no, name, price_cents, total_quantity, bucket_count,
                       sale_start, sale_end, admission_start, admission_end, reservation_version, entry_state)
                    VALUES (?, ?, 'P1', '升级前场次', 500, 10, 3, ?, ?, ?, ?, 1, 'REBUILDING')
                    """, V1_SESSION, ORGANIZER, WINDOW_START.getEpochSecond(), WINDOW_END.getEpochSecond(),
                    WINDOW_START.getEpochSecond(), WINDOW_END.getEpochSecond());
            jdbc.update(
                    "INSERT INTO inventory_bucket (session_id, bucket_no, remaining_quantity) VALUES (?, 0, 4), (?, 1, 3), (?, 2, 3)",
                    V1_SESSION, V1_SESSION, V1_SESSION);
            return new TransactionTestDataSource(pool);
        }

        /**
         * 为隔离测试提供只拦截指定 Mapper 方法的探针。
         *
         * @return 可复位的测试 SQL 探针
         */
        @Bean
        PurchaseSqlProbe purchaseSqlProbe() {
            return new PurchaseSqlProbe();
        }
    }
}
