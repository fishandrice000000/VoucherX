package com.voucherx.claim;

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

import com.voucherx.VoucherXApplication;
import com.voucherx.activity.ActivityConfiguration;
import com.voucherx.activity.ActivityPublicationService;
import com.voucherx.activity.CouponActivityMapper;
import com.voucherx.activity.PublishActivityCommand;
import com.voucherx.activity.PublishActivityResult.Published;
import com.voucherx.activity.TimeWindow;
import com.voucherx.claim.ClaimRegistrationService.Acceptance;
import com.voucherx.claim.ClaimRegistrationService.Problem;
import com.voucherx.claim.ClaimRegistrationService.Registered;
import com.voucherx.common.ResultUnavailableException;
import com.voucherx.coupon.UserCoupon;
import com.voucherx.coupon.UserCouponMapper;
import com.voucherx.observation.ClaimProcessingMetrics;
import com.voucherx.reservation.ClaimReservation;
import com.voucherx.testing.TransactionTestDataSource;
import com.voucherx.testing.TransactionTestDataSource.Fault;
import com.zaxxer.hikari.HikariDataSource;

/**
 * 在真实主库验证升级、受理数据与状态查回。每个测试使用独立的活动及申请数据。
 */
@SpringBootTest(classes = { VoucherXApplication.class,
        ClaimProcessingIT.Fixtures.class }, webEnvironment = SpringBootTest.WebEnvironment.NONE)
@Testcontainers
final class ClaimProcessingIT {

    /** MySQL 受理夹具中模拟由 Lua 核实的实例基线。 */
    private static final String REDIS_SERVER_ID = "1".repeat(40);

    /** Spring 启动前先把此 MySQL 容器迁移到 V1，以便验证现有发布数据可升级。 */
    @Container
    private static final MySQLContainer MYSQL = new MySQLContainer("mysql:8.0")
            .withDatabaseName("voucherx_batch2");

    /** V1 库中已经发布的活动编号。 */
    private static final long V1_ACTIVITY = 9001;

    /** 测试商家编号。 */
    private static final long MERCHANT = 1001;

    /** 在测试期间覆盖准入窗口的开始时刻。 */
    private static final Instant WINDOW_START = Instant.parse("2020-01-01T00:00:00Z");

    /** V1 夹具活动的固定截止时刻。 */
    private static final Instant WINDOW_END = Instant.parse("2100-01-01T00:00:00Z");

    /** 用纳秒精度核对入口到达时刻的主库往返。 */
    private static final Instant ARRIVED_AT = Instant.parse("2026-01-01T00:00:00.000000123Z");

    /** 为夹具写入和主库校验独立取得连接。 */
    @Autowired
    private JdbcTemplate jdbc;

    /** 读取并验证当前库迁移状态。 */
    @Autowired
    private Flyway flyway;

    /** 复查 V1 发布号与活动配置。 */
    @Autowired
    private ActivityPublicationService publications;

    /** 通过正式 Mapper 读写申请。 */
    @Autowired
    private ClaimRequestMapper requests;

    /** 通过正式 Mapper 读写来源券。 */
    @Autowired
    private UserCouponMapper coupons;

    /** 待验收的原号读取服务。 */
    @Autowired
    private ClaimQueryService queries;

    /** 执行活动验证和申请写入的受理服务。 */
    @Autowired
    private ClaimRegistrationService registration;

    /** 交付配置中的初始补发和行锁等待设置。 */
    @Autowired
    private ClaimProcessingProperties properties;

    /** 核对首次提交和重放计数的观察接口。 */
    @Autowired
    private ClaimProcessingMetrics metrics;

    /** 在真实事务结束和下次读库的边界注入故障。 */
    @Autowired
    private TransactionTestDataSource dataSource;

    /** 在实际持锁期间为竞争事务设置同步点。 */
    @Autowired
    private ClaimSqlProbe probe;

    /**
     * 创建 Spring 注入的 MySQL 测试实例。
     */
    ClaimProcessingIT() {
    }

    /**
     * 清除上一个用例的申请、券和附加活动。保留升级用的 V1 活动和原桶。
     */
    @BeforeEach
    void resetData() {
        dataSource.faultOnNextTransaction(null);
        probe.clear();
        jdbc.update("DELETE FROM user_coupon");
        jdbc.update("DELETE FROM claim_request");
        jdbc.update("DELETE FROM stock_bucket WHERE activity_id <> ?", V1_ACTIVITY);
        jdbc.update("DELETE FROM coupon_activity WHERE id <> ?", V1_ACTIVITY);
        jdbc.update("DELETE FROM `user`");
        jdbc.update("INSERT INTO `user` (id, nickname) VALUES (100, '小李'), (101, '小吴'), (102, '小周')");
    }

    /**
     * 验证 V1 已发布的数据升级后仍可查回，重跑迁移保留原活动及每桶初值。
     */
    @Test
    void upgradesPublishedV1ActivityAndReplaysIt() {
        assertThat(flyway.migrate().migrationsExecuted).isZero();
        assertThat(jdbc.queryForList(
                "SELECT version FROM flyway_schema_history WHERE success = TRUE ORDER BY installed_rank",
                String.class)).containsExactly("1", "2", "3", "4", "5");
        var configuration = new ActivityConfiguration("升级前活动", 500, 10, 3,
                new TimeWindow(WINDOW_START, WINDOW_END), new TimeWindow(WINDOW_START, WINDOW_END));
        assertThat(publications.publish(new PublishActivityCommand(MERCHANT, "P1", configuration, ARRIVED_AT)))
                .isEqualTo(new Published(V1_ACTIVITY, false));
        assertThat(jdbc.queryForList(
                "SELECT remaining_quantity FROM stock_bucket WHERE activity_id = ? ORDER BY bucket_no", Long.class,
                V1_ACTIVITY)).containsExactly(4L, 3L, 3L);
    }

    /**
     * 读回待处理、已失败、已关闭及已成功的申请，验证按身份和活动隔离。
     *
     * @throws Exception 原号查询出现非预期的依赖错误
     */
    @Test
    void readsFourStatesAndIsolatesRequestOwnership() throws Exception {
        ClaimReservation pending = reservation(V1_ACTIVITY, 100);
        ClaimReservation failed = reservation(V1_ACTIVITY, 100);
        ClaimReservation succeeded = reservation(V1_ACTIVITY, 100);
        ClaimReservation closed = reservation(V1_ACTIVITY, 100);
        Duration delay = Duration.ofSeconds(5).plusNanos(121);
        requests.insertPending(pending, ARRIVED_AT, delay);
        requests.insertPending(failed, ARRIVED_AT, delay);
        requests.insertPending(succeeded, ARRIVED_AT, delay);
        coupons.insert(new UserCoupon(808, succeeded.requestId(), 100, V1_ACTIVITY, null));
        requests.markSucceeded(succeeded.requestId());
        requests.markFailed(failed.requestId(), ClaimFailureReason.SOLD_OUT);
        insertClosed(closed);

        ClaimRequest row = requests.findById(pending.requestId()).orElseThrow();
        assertThat(row.reservation()).isEqualTo(pending);
        assertThat(row.arrivedAt()).isEqualTo(ARRIVED_AT);
        assertThat(row.nextRetryAt()).isEqualTo(row.acceptedAt().plus(delay));
        assertThat(queries.findForUser(100, pending.requestId()).orElseThrow())
                .isEqualTo(new ClaimDetails(pending.requestId(), V1_ACTIVITY, ClaimStatus.PENDING, null, null));
        assertThat(queries.findForUser(100, failed.requestId()).orElseThrow().failureReason())
                .isEqualTo(ClaimFailureReason.SOLD_OUT);
        assertThat(queries.findForUser(100, closed.requestId()).orElseThrow().status()).isEqualTo(ClaimStatus.CLOSED);
        assertThat(requests.findById(closed.requestId()).orElseThrow().acceptedAt()).isNull();
        assertThat(queries.findForUser(100, succeeded.requestId()).orElseThrow().coupon().id()).isEqualTo(808);
        assertThat(queries.findForUser(101, succeeded.requestId())).isEmpty();
        assertThat(queries.findForSubmission(100, V1_ACTIVITY, UUID.randomUUID())).isEmpty();
        assertThatThrownBy(() -> queries.findForSubmission(101, V1_ACTIVITY, pending.requestId()))
                .isInstanceOf(ClaimRequestConflictException.class);
        assertThatThrownBy(() -> queries.findForSubmission(100, V1_ACTIVITY + 1, pending.requestId()))
                .isInstanceOf(ClaimRequestConflictException.class);
    }

    /**
     * 成功申请的来源券缺失或归属错位时，查询报告主库事实无法核实。
     */
    @Test
    void cannotVerifySuccessfulRequestWithoutMatchingCoupon() {
        ClaimReservation request = reservation(V1_ACTIVITY, 100);
        requests.insertPending(request, ARRIVED_AT, Duration.ofSeconds(5));
        requests.markSucceeded(request.requestId());

        assertThatThrownBy(() -> queries.findForUser(100, request.requestId()))
                .isInstanceOf(ResultUnavailableException.class);
        coupons.insert(new UserCoupon(809, request.requestId(), 101, V1_ACTIVITY, null));
        assertThatThrownBy(() -> queries.findForSubmission(100, V1_ACTIVITY, request.requestId()))
                .isInstanceOf(ResultUnavailableException.class);
    }

    /**
     * 用持久的原号验证补发只更新下次检查时间，保持受理起点。
     */
    @Test
    void updatesDueTimeWithoutChangingAcceptanceTime() {
        ClaimReservation request = reservation(V1_ACTIVITY, 100);
        requests.insertPending(request, ARRIVED_AT, Duration.ofNanos(1));
        ClaimRequest before = requests.findById(request.requestId()).orElseThrow();

        assertThat(requests.findDue(5)).containsExactly(request.requestId());
        assertThat(requests.postponeIfDue(request.requestId(), Duration.ofSeconds(30))).isEqualTo(1);
        assertThat(requests.postponeIfDue(request.requestId(), Duration.ofSeconds(30))).isZero();
        ClaimRequest postponed = requests.findById(request.requestId()).orElseThrow();
        assertThat(postponed.acceptedAt()).isEqualTo(before.acceptedAt());
        assertThat(postponed.nextRetryAt()).isAfter(before.nextRetryAt());
        assertThat(requests.findDue(5)).isEmpty();

        requests.markFailed(request.requestId(), ClaimFailureReason.ALREADY_CLAIMED);
        ClaimRequest terminal = requests.findById(request.requestId()).orElseThrow();
        assertThat(terminal.acceptedAt()).isEqualTo(before.acceptedAt());
        assertThat(terminal.nextRetryAt()).isNull();
        assertThat(terminal.completedAt()).isNotNull();
    }

    /**
     * 并发登记同一号，确认只有一个写入首次受理，另一方查回同一份记录。
     *
     * @throws Exception 两个独立事务未在测试时限内答复
     */
    @Test
    void registersConcurrentCopiesOnceAndReplaysAfterVersionChanges() throws Exception {
        long activityId = publishOpen(10, 3, WINDOW_END);
        ClaimReservation request = reservation(activityId, 100);
        ClaimProcessingMetrics.Totals before = metrics.totals();

        List<Acceptance> replies = race(() -> accept(request, ARRIVED_AT), () -> accept(request, ARRIVED_AT));
        assertThat(replies).containsExactlyInAnyOrder(registered(request, true), registered(request, false));
        ClaimRequest original = requests.findById(request.requestId()).orElseThrow();
        assertThat(original.nextRetryAt()).isEqualTo(original.acceptedAt().plus(properties.firstCheckDelay()));
        assertThat(original.completedAt()).isNull();
        assertThat(coupons.findByClaimRequest(request.requestId())).isEmpty();
        assertThat(jdbc.queryForObject("SELECT SUM(remaining_quantity) FROM stock_bucket WHERE activity_id = ?",
                Long.class, activityId)).isEqualTo(10);
        assertThat(metrics.totals().firstAcceptances() - before.firstAcceptances()).isEqualTo(1);
        assertThat(metrics.totals().acceptanceReplays() - before.acceptanceReplays()).isEqualTo(1);

        jdbc.update("UPDATE coupon_activity SET entry_state = 'REBUILDING', reservation_version = 2 WHERE id = ?",
                activityId);
        assertThat(accept(request, WINDOW_END)).isEqualTo(registered(request, false));
        assertThat(requests.findById(request.requestId())).contains(original);
    }

    /**
     * 只有同版开放活动能接收新申请。领取截止前的入口时间仍可登记，永久关闭号始终查回关闭。
     */
    @Test
    void enforcesEntryAndArrivalWhileReplayingClosedAndConflict() {
        Instant claimEnd = Instant.parse("2026-02-01T00:00:00Z");
        long activityId = publishOpen(2, 1, claimEnd);
        ClaimReservation request = reservation(activityId, 100);
        assertThat(accept(request, claimEnd)).isEqualTo(Problem.OUTSIDE_CLAIM_WINDOW);
        assertThat(accept(request, WINDOW_START.minusNanos(1))).isEqualTo(Problem.OUTSIDE_CLAIM_WINDOW);

        jdbc.update("UPDATE coupon_activity SET entry_state = 'PAUSED_FOR_INSPECTION' WHERE id = ?", activityId);
        assertThat(accept(request, ARRIVED_AT)).isEqualTo(Problem.ENTRY_CHANGED);
        jdbc.update("UPDATE coupon_activity SET entry_state = 'OPEN', reservation_version = 2 WHERE id = ?",
                activityId);
        assertThat(accept(request, ARRIVED_AT)).isEqualTo(Problem.ENTRY_CHANGED);
        jdbc.update("UPDATE coupon_activity SET reservation_version = 1 WHERE id = ?", activityId);
        assertThat(accept(request, claimEnd.minusNanos(1))).isEqualTo(registered(request, true));

        ClaimReservation closed = reservation(activityId, 101);
        insertClosed(closed);
        assertThat(accept(closed, ARRIVED_AT)).isEqualTo(new Registered(
                new ClaimDetails(closed.requestId(), activityId, ClaimStatus.CLOSED, null, null), false));
        assertThat(accept(new ClaimReservation(activityId, 1, 102, closed.requestId()), ARRIVED_AT))
                .isEqualTo(Problem.REQUEST_CONFLICT);
        assertThat(registration.accept(new SubmitClaimCommand(102, activityId, closed.requestId(), ARRIVED_AT, true),
                closed, REDIS_SERVER_ID)).isEqualTo(Problem.REQUEST_CONFLICT);
    }

    /**
     * 活动更新持锁在先时，旧预占等待至换版提交后读取到新版本，无法登记。
     *
     * @throws Exception 等待语句或受理结果超时
     */
    @Test
    void waitsForVersionChangeAndRejectsOldReservation() throws Exception {
        long activityId = publishOpen(2, 1, WINDOW_END);
        ClaimReservation request = reservation(activityId, 100);
        try (var workers = Executors.newVirtualThreadPerTaskExecutor(); Connection holder = independentConnection()) {
            holder.setAutoCommit(false);
            try (var statement = holder.prepareStatement(
                    "UPDATE coupon_activity SET entry_state = 'REBUILDING', reservation_version = 2 WHERE id = ?")) {
                statement.setLong(1, activityId);
                assertThat(statement.executeUpdate()).isEqualTo(1);
            }
            Future<Acceptance> pending = workers.submit(() -> accept(request, ARRIVED_AT));
            awaitStatement("coupon_activity", "for share");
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
    void holdsActivityShareLockThroughAcceptanceCommit() throws Exception {
        long activityId = publishOpen(2, 1, WINDOW_END);
        ClaimReservation request = reservation(activityId, 100);
        CountDownLatch readyToInsert = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        probe.on(ClaimRequestMapper.class, "insertPending", operation -> {
            readyToInsert.countDown();
            assertThat(release.await(8, TimeUnit.SECONDS)).isTrue();
            return operation.proceed();
        });
        try (var workers = Executors.newVirtualThreadPerTaskExecutor()) {
            Future<Acceptance> pending = workers.submit(() -> accept(request, ARRIVED_AT));
            assertThat(readyToInsert.await(4, TimeUnit.SECONDS)).isTrue();
            Future<Integer> version = workers.submit(() -> jdbc.update(
                    "UPDATE coupon_activity SET entry_state = 'REBUILDING', reservation_version = 2 WHERE id = ?",
                    activityId));
            try {
                awaitStatement("update coupon_activity", "reservation_version = 2");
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
        long activityId = publishOpen(2, 1, WINDOW_END);
        ClaimReservation request = reservation(activityId, 100);
        assertThat(accept(request, ARRIVED_AT)).isEqualTo(registered(request, true));
        ClaimRequest before = requests.findById(request.requestId()).orElseThrow();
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
        long activityId = publishOpen(2, 1, WINDOW_END);
        ClaimReservation committed = reservation(activityId, 100);
        ClaimReservation rolledBack = reservation(activityId, 101);

        dataSource.faultOnNextTransaction(Fault.COMMITTED_WITHOUT_ACK);
        assertThat(accept(committed, ARRIVED_AT)).isEqualTo(Problem.OUTCOME_UNKNOWN);
        assertThat(queries.findForUser(100, committed.requestId()).orElseThrow().status())
                .isEqualTo(ClaimStatus.PENDING);
        assertThat(accept(committed, ARRIVED_AT)).isEqualTo(registered(committed, false));

        dataSource.faultOnNextTransaction(Fault.ROLLED_BACK_WITHOUT_ACK);
        assertThat(accept(rolledBack, ARRIVED_AT)).isEqualTo(Problem.OUTCOME_UNKNOWN);
        assertThat(queries.findForUser(101, rolledBack.requestId())).isEmpty();
        assertThat(accept(rolledBack, ARRIVED_AT)).isEqualTo(registered(rolledBack, true));
    }

    /**
     * 使真实 MySQL 接受、回滚或关闭分别先持有同号唯一键，核对每次只留下一个首行。
     * @throws Exception 竞争同步点或独立连接无法读取事实
     */
    @Test
    void closesOrAcceptsExactlyOneFirstRowAcrossBothCommitOrdersAndRollback() throws Exception {
        for (boolean rollbackFirstAcceptance : List.of(false, true)) {
            long activityId = publishOpen(2, 1, WINDOW_END);
            ClaimReservation request = reservation(activityId, 100);
            try (var workers = Executors.newVirtualThreadPerTaskExecutor();
                    Connection holder = independentConnection()) {
                holder.setAutoCommit(false);
                try (var statement = holder.prepareStatement("""
                        INSERT INTO claim_request
                        (request_id, activity_id, user_id, reservation_version, status,
                         arrived_at, accepted_at, next_retry_at)
                        VALUES (UNHEX(?), ?, 100, 1, 'PENDING', 1, 2, 3)
                        """)) {
                    statement.setString(1, request.requestId().toString().replace("-", ""));
                    statement.setLong(2, activityId);
                    assertThat(statement.executeUpdate()).isEqualTo(1);
                }
                var closing = workers.submit(() -> registration.closeIfAbsent(request, REDIS_SERVER_ID));
                awaitStatement("insert into claim_request", "closed");
                assertThat(closing.isDone()).isFalse();
                if (rollbackFirstAcceptance) {
                    holder.rollback();
                } else {
                    holder.commit();
                }
                ClaimRequest result = closing.get(8, TimeUnit.SECONDS).orElseThrow();
                assertThat(result.status())
                        .isEqualTo(rollbackFirstAcceptance ? ClaimStatus.CLOSED : ClaimStatus.PENDING);
                assertThat(requests.findById(request.requestId())).contains(result);
            }
        }

        long activityId = publishOpen(2, 1, WINDOW_END);
        ClaimReservation request = reservation(activityId, 101);
        CountDownLatch hasClosed = new CountDownLatch(1);
        CountDownLatch commit = new CountDownLatch(1);
        probe.on(ClaimRequestMapper.class, "insertClosed", operation -> {
            Object result = operation.proceed();
            hasClosed.countDown();
            assertThat(commit.await(8, TimeUnit.SECONDS)).isTrue();
            return result;
        });
        try (var workers = Executors.newVirtualThreadPerTaskExecutor()) {
            var closing = workers.submit(() -> registration.closeIfAbsent(request, REDIS_SERVER_ID));
            assertThat(hasClosed.await(5, TimeUnit.SECONDS)).isTrue();
            var accepting = workers.submit(() -> accept(request, ARRIVED_AT));
            try {
                awaitStatement("insert into claim_request", "pending");
                assertThat(accepting.isDone()).isFalse();
            } finally {
                commit.countDown();
            }
            assertThat(closing.get(8, TimeUnit.SECONDS).orElseThrow().status()).isEqualTo(ClaimStatus.CLOSED);
            assertThat(accepting.get(8, TimeUnit.SECONDS)).isEqualTo(new Registered(
                    new ClaimDetails(request.requestId(), activityId, ClaimStatus.CLOSED, null, null), false));
        }
    }

    /**
     * 撤销基线先提交时拒绝迟到关闭；可信暂停下已经提交的关闭结果在撤销和换版后仍能查回。
     * @throws Exception 无法读取两种次序下的主库事实
     */
    @Test
    void usesCommittedBaselineAndKeepsEarlierClosedResult() throws Exception {
        long activity = publishOpen(4, 1, Instant.parse("2026-02-01T00:00:00Z"));
        ClaimReservation closed = reservation(activity, 100);
        ClaimReservation late = reservation(activity, 101);
        jdbc.update("UPDATE coupon_activity SET entry_state = 'PAUSED_FOR_INSPECTION' WHERE id = ?", activity);
        ClaimRequest first = registration.closeIfAbsent(closed, REDIS_SERVER_ID).orElseThrow();
        assertThat(first.status()).isEqualTo(ClaimStatus.CLOSED);
        assertThat(first.arrivedAt()).isNull();
        assertThat(first.acceptedAt()).isNull();
        assertThat(first.nextRetryAt()).isNull();
        assertThat(first.completedAt()).isNotNull();

        try (var workers = Executors.newVirtualThreadPerTaskExecutor(); Connection holder = independentConnection()) {
            holder.setAutoCommit(false);
            try (var statement = holder
                    .prepareStatement("UPDATE coupon_activity SET redis_server_id = NULL WHERE id = ?")) {
                statement.setLong(1, activity);
                assertThat(statement.executeUpdate()).isEqualTo(1);
            }
            var closing = workers.submit(() -> registration.closeIfAbsent(late, REDIS_SERVER_ID));
            awaitStatement("coupon_activity", "for share");
            holder.commit();
            assertThat(closing.get(8, TimeUnit.SECONDS)).isEmpty();
        }
        assertThat(requests.findById(late.requestId())).isEmpty();
        jdbc.update("UPDATE coupon_activity SET reservation_version = 2, entry_state = 'REBUILDING' WHERE id = ?",
                activity);
        assertThat(registration.closeIfAbsent(closed, REDIS_SERVER_ID)).contains(first);
        assertThat(registration.closeIfAbsent(late, REDIS_SERVER_ID)).isEmpty();
    }

    /**
     * 关闭实际提交或回滚后均可能丢失确认，后续复查才给出最终事实。
     * @throws Exception 在恢复后未能查实关闭
     */
    @Test
    void verifiesBothActualCloseOutcomesAfterCommitReplyIsLost() throws Exception {
        long activity = publishOpen(2, 1, WINDOW_END);
        ClaimReservation committed = reservation(activity, 100);
        ClaimReservation rolledBack = reservation(activity, 101);
        dataSource.faultOnNextTransaction(Fault.COMMITTED_WITHOUT_ACK);
        assertThatThrownBy(() -> registration.closeIfAbsent(committed, REDIS_SERVER_ID))
                .isInstanceOf(ResultUnavailableException.class);
        assertThat(registration.closeIfAbsent(committed, REDIS_SERVER_ID).orElseThrow().status())
                .isEqualTo(ClaimStatus.CLOSED);

        dataSource.faultOnNextTransaction(Fault.ROLLED_BACK_WITHOUT_ACK);
        assertThatThrownBy(() -> registration.closeIfAbsent(rolledBack, REDIS_SERVER_ID))
                .isInstanceOf(ResultUnavailableException.class);
        assertThat(requests.findById(rolledBack.requestId())).isEmpty();
        assertThat(registration.closeIfAbsent(rolledBack, REDIS_SERVER_ID).orElseThrow().status())
                .isEqualTo(ClaimStatus.CLOSED);
    }

    /**
     * 数据源无法读取时，按号查询和受理各自保有明确的临时失败路径。
     */
    @Test
    void keepsUnavailableDistinctFromMissingClaim() {
        ClaimReservation request = reservation(V1_ACTIVITY, 100);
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
     * 用第一批发布建立完整的活动和库存，再在夹具中打开首版入口。
     *
     * @param quantity 总发行量
     * @param bucketCount 分片数
     * @param end 本用例的领券和用券截止
     * @return 主库新发布的活动 ID
     */
    private long publishOpen(long quantity, int bucketCount, Instant end) {
        return publishOpen(quantity, bucketCount, new TimeWindow(WINDOW_START, end), new TimeWindow(WINDOW_START, end));
    }

    /**
     * 用第一批发布创建指定两个窗口的活动，并在夹具中将其置为同版开放。
     *
     * @param quantity 总发行量
     * @param bucketCount 分片数
     * @param claimWindow 领取窗口
     * @param useWindow 用券窗口
     * @return 活动及完整库存完成持久化后的编号
     */
    private long publishOpen(long quantity, int bucketCount, TimeWindow claimWindow, TimeWindow useWindow) {
        var configuration = new ActivityConfiguration("测试活动", 500, quantity, bucketCount, claimWindow, useWindow);
        Published published = (Published) publications.publish(new PublishActivityCommand(MERCHANT,
                UUID.randomUUID().toString(), configuration, ARRIVED_AT));
        jdbc.update("UPDATE coupon_activity SET entry_state = 'OPEN', redis_server_id = ? WHERE id = ?",
                REDIS_SERVER_ID, published.activityId());
        return published.activityId();
    }

    /**
     * 按测试预占归属组装并执行一次真实登记。
     *
     * @param reservation 活动版本、账号与全局原号
     * @param arrivedAt 服务端本次到达时刻
     * @return MySQL 受理服务给出的结果
     */
    private Acceptance accept(ClaimReservation reservation, Instant arrivedAt) {
        return registration.accept(new SubmitClaimCommand(reservation.userId(), reservation.activityId(),
                reservation.requestId(), arrivedAt, false), reservation, REDIS_SERVER_ID);
    }

    /**
     * 构造本用例预期的已登记待处理结果。
     *
     * @param reservation 期望返回的申请归属
     * @param first 预期是否为本次首次提交
     * @return 可与服务结果直接比较的受理记录
     */
    private Registered registered(ClaimReservation reservation, boolean first) {
        return new Registered(new ClaimDetails(reservation.requestId(), reservation.activityId(), ClaimStatus.PENDING,
                null, null), first);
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
     * 创建指定活动及用户的测试预占。数据库验证仍使用生产 Mapper 和事务。
     *
     * @param activityId 测试活动编号
     * @param userId 测试用户编号
     * @return 第 1 版活动上的新申请预占
     */
    private ClaimReservation reservation(long activityId, long userId) {
        return new ClaimReservation(activityId, 1, userId, UUID.randomUUID());
    }

    /**
     * 预置第五批才由巡检写入的关闭行，供本批验证查回。
     *
     * @param reservation 关闭行要保留的原预占
     */
    private void insertClosed(ClaimReservation reservation) {
        jdbc.update("""
                INSERT INTO claim_request
                  (request_id, activity_id, user_id, reservation_version, status, completed_at)
                VALUES (UUID_TO_BIN(?), ?, ?, ?, 'CLOSED', UNIX_TIMESTAMP())
                """, reservation.requestId().toString(), reservation.activityId(), reservation.userId(),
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
            jdbc.update("INSERT INTO merchant (id, name) VALUES (?, '南门奶茶店')", MERCHANT);
            jdbc.update("""
                    INSERT INTO coupon_activity
                      (id, merchant_id, publish_request_no, name, face_value_cents, total_quantity, bucket_count,
                       claim_start, claim_end, use_start, use_end, reservation_version, entry_state)
                    VALUES (?, ?, 'P1', '升级前活动', 500, 10, 3, ?, ?, ?, ?, 1, 'REBUILDING')
                    """, V1_ACTIVITY, MERCHANT, WINDOW_START.getEpochSecond(), WINDOW_END.getEpochSecond(),
                    WINDOW_START.getEpochSecond(), WINDOW_END.getEpochSecond());
            jdbc.update(
                    "INSERT INTO stock_bucket (activity_id, bucket_no, remaining_quantity) VALUES (?, 0, 4), (?, 1, 3), (?, 2, 3)",
                    V1_ACTIVITY, V1_ACTIVITY, V1_ACTIVITY);
            return new TransactionTestDataSource(pool);
        }

        /**
         * 为隔离测试提供只拦截指定 Mapper 方法的探针。
         *
         * @return 可复位的测试 SQL 探针
         */
        @Bean
        ClaimSqlProbe claimSqlProbe() {
            return new ClaimSqlProbe();
        }
    }
}
