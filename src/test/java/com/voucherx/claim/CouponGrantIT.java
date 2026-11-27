package com.voucherx.claim;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Locale;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.context.properties.bind.Bindable;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.core.env.Environment;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.TestPropertySource;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mysql.MySQLContainer;

import com.voucherx.VoucherXApplication;
import com.voucherx.activity.ActivityConfiguration;
import com.voucherx.activity.ActivityPublicationService;
import com.voucherx.activity.PublishActivityCommand;
import com.voucherx.activity.PublishActivityResult.Published;
import com.voucherx.activity.StockBucketMapper;
import com.voucherx.activity.TimeWindow;
import com.voucherx.claim.ClaimRegistrationService.Registered;
import com.voucherx.coupon.UserCouponMapper;
import com.voucherx.coupon.grant.CouponGrantResult;
import com.voucherx.coupon.grant.CouponGrantResult.Failed;
import com.voucherx.coupon.grant.CouponGrantResult.Granted;
import com.voucherx.coupon.grant.CouponGrantResult.Retry;
import com.voucherx.coupon.grant.CouponGrantService;
import com.voucherx.coupon.grant.CouponGrantTransaction;
import com.voucherx.observation.ClaimProcessingMetrics;
import com.voucherx.reservation.ClaimReservation;
import com.voucherx.testing.TransactionTestDataSource;
import com.voucherx.testing.TransactionTestDataSource.Fault;
import com.zaxxer.hikari.HikariDataSource;

/**
 * 在隔离的真实 MySQL 上验证发券事务、库存竞争和原号结果查回。
 */
@SpringBootTest(classes = { VoucherXApplication.class,
        CouponGrantIT.Fixtures.class }, webEnvironment = SpringBootTest.WebEnvironment.NONE, properties = {
                "voucherx.claim.max-bucket-attempts=2",
                "voucherx.claim.lock-wait-seconds=6",
                "mybatis-plus.configuration.default-statement-timeout=8"
        })
@Testcontainers
final class CouponGrantIT {

    /** 主库发券夹具创建预占时对应的实例基线。 */
    private static final String REDIS_SERVER_ID = "1".repeat(40);

    /** 为发券场景建立独立 InnoDB 数据库及池。 */
    @Container
    private static final MySQLContainer MYSQL = new MySQLContainer("mysql:8.0")
            .withDatabaseName("voucherx_batch2_grant");

    /** 夹具活动可以接收该到达时刻的申请。 */
    private static final Instant WINDOW_START = Instant.parse("2020-01-01T00:00:00Z");

    /** 验证领券资格和发券处理时刻来自各自的时间来源。 */
    private static final Instant ARRIVED_AT = Instant.parse("2026-01-01T00:00:00.000000123Z");

    /** 大多数活动使用远于本轮验证的截止。 */
    private static final Instant WINDOW_END = Instant.parse("2100-01-01T00:00:00Z");

    /** 在发券服务之外读取已提交行与锁等待会话。 */
    @Autowired
    private JdbcTemplate jdbc;

    /** 建立首版库存的真实发布服务。 */
    @Autowired
    private ActivityPublicationService publications;

    /** 写入可信预占的正式受理服务。 */
    @Autowired
    private ClaimRegistrationService registration;

    /** 按号读取已提交的申请状态。 */
    @Autowired
    private ClaimRequestMapper requests;

    /** 查询已提交的来源券。 */
    @Autowired
    private UserCouponMapper coupons;

    /** 执行完整的选桶、发券和原号重放。 */
    @Autowired
    private CouponGrantService grants;

    /** 独立调用一次单桶事务，便于在两条库存行上制造真实竞争。 */
    @Autowired
    private CouponGrantTransaction transactions;

    /** 查回本人持有的已提交终态。 */
    @Autowired
    private ClaimQueryService queries;

    /** 核对首次终态和重放各自的计数。 */
    @Autowired
    private ClaimProcessingMetrics metrics;

    /** 在真实提交点注入可观察的故障。 */
    @Autowired
    private TransactionTestDataSource dataSource;

    /** 在真实 Mapper 语句完成前后安排同步点。 */
    @Autowired
    private ClaimSqlProbe probe;

    /**
     * 创建由 Spring 注入测试依赖的实例。
     */
    CouponGrantIT() {
    }

    /**
     * 隔离每个用例的活动、状态和故障条件。
     */
    @BeforeEach
    void resetDatabase() {
        probe.clear();
        dataSource.faultOnNextTransaction(null);
        jdbc.update("DELETE FROM user_coupon");
        jdbc.update("DELETE FROM claim_request");
        jdbc.update("DELETE FROM stock_bucket");
        jdbc.update("DELETE FROM coupon_activity");
        jdbc.update("DELETE FROM `user`");
        jdbc.update("DELETE FROM merchant");
        jdbc.update("INSERT INTO merchant (id, name) VALUES (1001, '测试商家')");
        jdbc.update("INSERT INTO `user` (id, nickname) VALUES (100, '小李'), (101, '小周'), (102, '小吴'), (103, '小郑')");
    }

    /**
     * 竞争同号的发券调用只提交一次。重放及本人查询均返回同一张来源券。
     *
     * @throws Exception 同号并发未在测试时限内结束，或原号读取失败
     */
    @Test
    void grantsConcurrentCopiesOnceAndReplaysOriginalCoupon() throws Exception {
        long activityId = publishOpen(10, 3, WINDOW_END);
        ClaimReservation reservation = pending(activityId, 100);
        UUID requestId = reservation.requestId();
        Instant acceptedAt = row(requestId).acceptedAt();
        var before = metrics.totals();

        List<CouponGrantResult> replies = race(() -> grants.grantCoupon(requestId),
                () -> grants.grantCoupon(requestId));
        Granted first = replies.stream().map(Granted.class::cast).filter(Granted::firstCompletion).findFirst()
                .orElseThrow();
        Granted replay = new Granted(reservation, first.couponId(), false);
        assertThat(replies).containsExactlyInAnyOrder(first, replay);
        assertThat(grants.grantCoupon(requestId)).isEqualTo(replay);
        assertThat(queries.findForUser(100, requestId).orElseThrow().coupon().id()).isEqualTo(first.couponId());
        assertThat(row(requestId).status()).isEqualTo(ClaimStatus.SUCCEEDED);
        assertThat(row(requestId).acceptedAt()).isEqualTo(acceptedAt);
        assertThat(row(requestId).nextRetryAt()).isNull();
        assertThat(metrics.totals().firstCompletions() - before.firstCompletions()).isEqualTo(1);
        assertThat(metrics.totals().firstGrants() - before.firstGrants()).isEqualTo(1);
        assertThat(metrics.totals().grantReplays() - before.grantReplays()).isEqualTo(2);
        assertThat(bucketBalances(activityId)).containsExactly(4L, 2L, 3L);
        assertConservation(activityId, 1);
    }

    /**
     * 两个已受理原号均通过限领预查并扣到不同桶，败者命中真实限领键后撤回扣减。
     *
     * @throws Exception 并发事务或同步点超过时限
     */
    @Test
    void rollsBackDecrementOnRealPerUserUniqueConflict() throws Exception {
        long activityId = publishOpen(2, 2, WINDOW_END);
        ClaimReservation left = pending(activityId, 100);
        ClaimReservation right = pending(activityId, 100);
        CyclicBarrier bothChecked = new CyclicBarrier(2);
        AtomicInteger prechecks = new AtomicInteger();
        AtomicInteger successfulDebits = new AtomicInteger();
        AtomicInteger uniqueConflicts = new AtomicInteger();
        probe.on(UserCouponMapper.class, "findForUser", operation -> {
            Object result = operation.proceed();
            if (prechecks.getAndIncrement() < 2) {
                assertThat((List<?>) result).isEmpty();
                bothChecked.await(5, TimeUnit.SECONDS);
            }
            return result;
        });
        probe.on(StockBucketMapper.class, "decrementIfAvailable", operation -> {
            Object result = operation.proceed();
            if (result.equals(1)) {
                successfulDebits.incrementAndGet();
            }
            return result;
        });
        probe.on(UserCouponMapper.class, "insert", operation -> {
            try {
                return operation.proceed();
            } catch (Throwable failure) {
                for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
                    if (cause instanceof SQLException sql && sql.getErrorCode() == 1062
                            && sql.getMessage().contains("uk_user_coupon_activity_user")) {
                        uniqueConflicts.incrementAndGet();
                        break;
                    }
                }
                throw failure;
            }
        });
        try {
            List<CouponGrantResult> replies = race(() -> transact(left, 0), () -> transact(right, 1));
            Granted winner = replies.stream().filter(Granted.class::isInstance).map(Granted.class::cast).findFirst()
                    .orElseThrow();
            ClaimReservation loser = winner.reservation().equals(left) ? right : left;
            assertThat(replies).containsExactlyInAnyOrder(winner,
                    new Failed(loser, ClaimFailureReason.ALREADY_CLAIMED, true));
            assertThat(successfulDebits.get()).isEqualTo(2);
            assertThat(uniqueConflicts.get()).isEqualTo(1);
            assertThat(coupons.findByClaimRequest(loser.requestId())).isEmpty();
            assertThat(row(loser.requestId()).failureReason()).isEqualTo(ClaimFailureReason.ALREADY_CLAIMED);
            assertThat(bucketBalances(activityId)).containsExactlyElementsOf(
                    winner.reservation().equals(left) ? List.of(0L, 1L) : List.of(1L, 0L));
            assertConservation(activityId, 1);
        } finally {
            probe.clear();
        }
    }

    /**
     * 两个账号的首桶都空，另一桶的最后一张只给一人，另一笔根据主库新快照写售罄。
     *
     * @throws Exception 并发发券未能按时结束
     */
    @Test
    void usesAnotherBucketAndOnlyGrantsTheLastCouponOnce() throws Exception {
        long activityId = publishOpen(2, 2, WINDOW_END);
        assertThat(transact(pending(activityId, 101), 0)).isInstanceOf(Granted.class);
        ClaimReservation left = pending(activityId, 100);
        ClaimReservation right = pending(activityId, 102);
        assertThat(bucketBalances(activityId)).containsExactly(0L, 1L);

        List<CouponGrantResult> replies = race(() -> grants.grantCoupon(left.requestId()),
                () -> grants.grantCoupon(right.requestId()));
        Granted winner = replies.stream().filter(Granted.class::isInstance).map(Granted.class::cast).findFirst()
                .orElseThrow();
        ClaimReservation loser = winner.reservation().equals(left) ? right : left;
        assertThat(replies).containsExactlyInAnyOrder(winner, new Failed(loser, ClaimFailureReason.SOLD_OUT, true));
        assertThat(grants.grantCoupon(loser.requestId()))
                .isEqualTo(new Failed(loser, ClaimFailureReason.SOLD_OUT, false));
        assertThat(bucketBalances(activityId)).containsExactly(0L, 0L);
        assertConservation(activityId, 2);
    }

    /**
     * 正余额候选被其他事务抢先扣完，本次预算耗尽时保留待处理，下一次可领到别的桶。
     */
    @Test
    void leavesRequestPendingWhenBudgetEndsWithStockAvailable() {
        long activityId = publishOpen(3, 3, WINDOW_END);
        assertThat(transact(pending(activityId, 101), 0)).isInstanceOf(Granted.class);
        ClaimReservation racing = pending(activityId, 102);
        ClaimReservation other = pending(activityId, 103);
        AtomicBoolean firstSnapshot = new AtomicBoolean(true);
        probe.on(StockBucketMapper.class, "findPositiveBuckets", operation -> {
            Object result = operation.proceed();
            if (firstSnapshot.getAndSet(false)) {
                assertThat(transact(other, 1)).isInstanceOf(Granted.class);
            }
            return result;
        });
        try {
            assertThat(grants.grantCoupon(racing.requestId())).isEqualTo(Retry.CONTENTION);
            assertThat(row(racing.requestId()).status()).isEqualTo(ClaimStatus.PENDING);
            assertThat(bucketBalances(activityId)).containsExactly(0L, 0L, 1L);
        } finally {
            probe.clear();
        }
        assertThat(grants.grantCoupon(racing.requestId())).isInstanceOf(Granted.class);
        assertConservation(activityId, 3);
    }

    /**
     * 使用只允许扣减一个候选桶的服务配置，校验首次选择和候选丢失后的裁决。
     */
    @Nested
    @TestPropertySource(properties = "voucherx.claim.max-bucket-attempts=1")
    final class WithOneBucketAttempt {

        /** 由预算为一的 Spring 应用配置装配的发券服务。 */
        @Autowired
        private CouponGrantService singleAttemptGrants;

        /** 核对本组用例实际生效的尝试预算。 */
        @Autowired
        private ClaimProcessingProperties singleAttemptProperties;

        /** 作用于预算为一的应用上下文的 Mapper 探针。 */
        @Autowired
        private ClaimSqlProbe singleAttemptProbe;

        /**
         * 由 JUnit 创建本组仅尝试一个桶的用例。
         */
        WithOneBucketAttempt() {
        }

        /**
         * 确认配置覆盖实际绑定到本组发券服务。
         */
        @BeforeEach
        void usesSingleAttemptConfiguration() {
            assertThat(singleAttemptProperties.maxBucketAttempts()).isEqualTo(1);
        }

        /**
         * 在当前用例结束后移除该应用上下文的 SQL 探针。
         */
        @AfterEach
        void clearProbe() {
            singleAttemptProbe.clear();
        }

        /**
         * 首桶有货时优先从首桶发券。它扣空后，另一申请的一次尝试发出末券并可原号查回。
         */
        @Test
        void grantsLastCouponWithOneAttemptWhenFirstBucketIsEmpty() {
            long activityId = publishOpen(2, 2, WINDOW_END);
            ClaimReservation first = pending(activityId, 100);
            ClaimReservation last = pending(activityId, 102);
            AtomicInteger debitAttempts = countDebitAttempts();

            assertThat(singleAttemptGrants.grantCoupon(first.requestId())).isInstanceOf(Granted.class);
            assertThat(debitAttempts.get()).isEqualTo(1);
            assertThat(bucketBalances(activityId)).containsExactly(0L, 1L);

            CouponGrantResult result = singleAttemptGrants.grantCoupon(last.requestId());
            assertThat(result).isInstanceOfSatisfying(Granted.class, grant -> {
                assertThat(grant.firstCompletion()).isTrue();
                assertThat(singleAttemptGrants.grantCoupon(last.requestId()))
                        .isEqualTo(new Granted(last, grant.couponId(), false));
                assertThat(coupons.findByClaimRequest(last.requestId()).orElseThrow().id()).isEqualTo(grant.couponId());
            });
            assertThat(debitAttempts.get()).isEqualTo(2);
            assertThat(row(last.requestId()).status()).isEqualTo(ClaimStatus.SUCCEEDED);
            assertThat(bucketBalances(activityId)).containsExactly(0L, 0L);
            assertConservation(activityId, 2);
        }

        /**
         * 让真实发券事务抢先扣空初选候选，验证新快照区分整场售罄与仍有余额。
         *
         * @param bucketCount 桶数与总发行量，三桶时抢先扣减后还有另一桶
         */
        @ParameterizedTest
        @ValueSource(ints = { 2, 3 })
        void usesFreshSnapshotWhenSelectedBucketIsTaken(int bucketCount) {
            long activityId = publishOpen(bucketCount, bucketCount, WINDOW_END);
            assertThat(transact(pending(activityId, 101), 0)).isInstanceOf(Granted.class);
            ClaimReservation request = pending(activityId, 102);
            ClaimReservation competitor = pending(activityId, 103);
            AtomicInteger debitAttempts = countDebitAttempts();
            AtomicInteger snapshotReads = new AtomicInteger();
            CouponGrantResult result;
            try (var workers = Executors.newVirtualThreadPerTaskExecutor()) {
                singleAttemptProbe.on(StockBucketMapper.class, "findPositiveBuckets", operation -> {
                    Object snapshot = operation.proceed();
                    if (snapshotReads.incrementAndGet() == 1) {
                        assertThat(workers.submit(() -> transact(competitor, 1)).get(5, TimeUnit.SECONDS))
                                .isInstanceOf(Granted.class);
                    }
                    return snapshot;
                });
                result = singleAttemptGrants.grantCoupon(request.requestId());
            }
            assertThat(debitAttempts.get()).isEqualTo(1);
            assertThat(snapshotReads.get()).isEqualTo(2);
            assertConservation(activityId, 2);
            if (bucketCount == 2) {
                assertThat(result).isEqualTo(new Failed(request, ClaimFailureReason.SOLD_OUT, true));
                assertThat(row(request.requestId()).failureReason()).isEqualTo(ClaimFailureReason.SOLD_OUT);
                assertThat(bucketBalances(activityId)).containsExactly(0L, 0L);
            } else {
                assertThat(result).isEqualTo(Retry.CONTENTION);
                assertThat(row(request.requestId()).status()).isEqualTo(ClaimStatus.PENDING);
                assertThat(bucketBalances(activityId)).containsExactly(0L, 0L, 1L);
                assertThat(singleAttemptGrants.grantCoupon(request.requestId())).isInstanceOf(Granted.class);
                assertThat(debitAttempts.get()).isEqualTo(2);
                assertConservation(activityId, 3);
            }
        }

        /**
         * 只计当前调用线程实际执行的扣桶语句，独立竞争方的扣桶另行验证。
         *
         * @return 从登记探针起累计的扣桶尝试数
         */
        private AtomicInteger countDebitAttempts() {
            AtomicInteger attempts = new AtomicInteger();
            Thread caller = Thread.currentThread();
            singleAttemptProbe.on(StockBucketMapper.class, "decrementIfAvailable", operation -> {
                if (Thread.currentThread() == caller) {
                    attempts.incrementAndGet();
                }
                return operation.proceed();
            });
            return attempts;
        }
    }

    /**
     * 发券线程先等申请行锁，取锁时 MySQL 时钟已跨过截止，库存保持未扣状态。
     *
     * @throws Exception 无法取得隔离连接、协调锁等待或读到发券结果
     */
    @Test
    void rechecksTimeAfterWaitingForClaimLock() throws Exception {
        Instant cutoff = databaseTime().plusSeconds(4);
        long activityId = publishOpen(1, 1, cutoff);
        ClaimReservation reservation = pending(activityId, 100);
        try (var workers = Executors.newVirtualThreadPerTaskExecutor(); Connection holder = independentConnection()) {
            holder.setAutoCommit(false);
            lockClaim(holder, reservation.requestId());
            Future<CouponGrantResult> result = workers.submit(() -> grants.grantCoupon(reservation.requestId()));
            awaitStatement("claim_request", "for update");
            assertThat(databaseTime()).isBefore(cutoff);
            awaitCutoff(cutoff);
            holder.rollback();
            assertThat(result.get(8, TimeUnit.SECONDS))
                    .isEqualTo(new Failed(reservation, ClaimFailureReason.USE_WINDOW_ENDED, true));
        }
        assertThat(row(reservation.requestId()).failureReason()).isEqualTo(ClaimFailureReason.USE_WINDOW_ENDED);
        assertThat(bucketBalances(activityId)).containsExactly(1L);
        assertConservation(activityId, 0);
    }

    /**
     * 资格复核通过后才等库存锁。即使等到截止后，本次事务也能扣桶并留下可重放的成功事实。
     *
     * @throws Exception 无法取得隔离连接、协调库存锁或取到发券结果
     */
    @Test
    void grantsAfterStockLockWaitCrossesCutoffFollowingEligibilityCheck() throws Exception {
        Instant cutoff = databaseTime().plusSeconds(4);
        long activityId = publishOpen(1, 1, cutoff);
        ClaimReservation reservation = pending(activityId, 100);
        Granted first;
        try (var workers = Executors.newVirtualThreadPerTaskExecutor(); Connection holder = independentConnection()) {
            holder.setAutoCommit(false);
            lockBucket(holder, activityId);
            Future<CouponGrantResult> result = workers.submit(() -> grants.grantCoupon(reservation.requestId()));
            awaitStatement("update stock_bucket", "remaining_quantity");
            assertThat(databaseTime()).isBefore(cutoff);
            awaitCutoff(cutoff);
            holder.rollback();
            first = (Granted) result.get(8, TimeUnit.SECONDS);
        }
        assertThat(first.firstCompletion()).isTrue();
        assertThat(coupons.findByClaimRequest(reservation.requestId()).orElseThrow().grantedAt())
                .isAfterOrEqualTo(cutoff);
        assertThat(grants.grantCoupon(reservation.requestId()))
                .isEqualTo(new Granted(reservation, first.couponId(), false));
        assertThat(bucketBalances(activityId)).containsExactly(0L);
        assertConservation(activityId, 1);
    }

    /**
     * 已受理申请在领取结束到用券开始之间可发。已领与售罄同时发生时，优先保留已领原因。
     */
    @Test
    void issuesBeforeUseStartsAndChecksAlreadyClaimedBeforeSoldOut() {
        long activityId = publishOpen(1, 1,
                new TimeWindow(WINDOW_START, Instant.parse("2026-02-01T00:00:00Z")),
                new TimeWindow(Instant.parse("2099-01-01T00:00:00Z"), WINDOW_END));
        assertThat(grants.grantCoupon(pending(activityId, 100).requestId())).isInstanceOf(Granted.class);
        ClaimReservation repeatUser = pending(activityId, 100);
        assertThat(grants.grantCoupon(repeatUser.requestId()))
                .isEqualTo(new Failed(repeatUser, ClaimFailureReason.ALREADY_CLAIMED, true));
        ClaimReservation anotherUser = pending(activityId, 101);
        assertThat(grants.grantCoupon(anotherUser.requestId()))
                .isEqualTo(new Failed(anotherUser, ClaimFailureReason.SOLD_OUT, true));
        assertConservation(activityId, 1);
    }

    /**
     * 查无、已关闭和已成功但无法核实来源券走各自的可重试结果。
     */
    @Test
    void keepsInvalidAndUnverifiableMessagesOutOfCouponWrites() {
        long activityId = publishOpen(1, 1, WINDOW_END);
        assertThat(grants.grantCoupon(UUID.randomUUID())).isEqualTo(Retry.INVALID_REQUEST);
        UUID closed = UUID.randomUUID();
        jdbc.update("""
                INSERT INTO claim_request
                  (request_id, activity_id, user_id, reservation_version, status, completed_at)
                VALUES (UUID_TO_BIN(?), ?, 100, 1, 'CLOSED', UNIX_TIMESTAMP())
                """, closed.toString(), activityId);
        assertThat(grants.grantCoupon(closed)).isEqualTo(Retry.INVALID_REQUEST);
        ClaimReservation inconsistent = pending(activityId, 100);
        requests.markSucceeded(inconsistent.requestId());
        assertThat(grants.grantCoupon(inconsistent.requestId())).isEqualTo(Retry.PRIMARY_UNAVAILABLE);
        assertThat(bucketBalances(activityId)).containsExactly(1L);
        assertConservation(activityId, 0);
    }

    /**
     * 候选库存查询失败时保留待处理。恢复后重新取得空的活动级快照才写售罄。
     */
    @Test
    void neverWritesSoldOutWhenInventoryReadFails() {
        long activityId = publishOpen(1, 1, WINDOW_END);
        assertThat(grants.grantCoupon(pending(activityId, 100).requestId())).isInstanceOf(Granted.class);
        ClaimReservation pending = pending(activityId, 101);
        probe.on(StockBucketMapper.class, "findPositiveBuckets", operation -> {
            throw new DataAccessResourceFailureException("test could not read inventory");
        });
        try {
            assertThat(grants.grantCoupon(pending.requestId())).isEqualTo(Retry.PRIMARY_UNAVAILABLE);
            assertThat(row(pending.requestId()).status()).isEqualTo(ClaimStatus.PENDING);
        } finally {
            probe.clear();
        }
        assertThat(grants.grantCoupon(pending.requestId()))
                .isEqualTo(new Failed(pending, ClaimFailureReason.SOLD_OUT, true));
        assertConservation(activityId, 1);
    }

    /**
     * 真正的库存桶锁等待超时先于语句时限，结束整笔尝试。库存锁仍未释放时可从另一连接取得申请锁。
     *
     * @throws Exception 独立连接或发券等待出现测试故障
     */
    @Test
    void rollsBackWholeAttemptOnInnoDbLockTimeout() throws Exception {
        long activityId = publishOpen(1, 1, WINDOW_END);
        ClaimReservation pending = pending(activityId, 100);
        try (var workers = Executors.newVirtualThreadPerTaskExecutor();
                Connection holder = independentConnection();
                Connection checker = independentConnection()) {
            holder.setAutoCommit(false);
            checker.setAutoCommit(false);
            lockBucket(holder, activityId);
            Future<CouponGrantResult> result = workers.submit(() -> grants.grantCoupon(pending.requestId()));
            awaitStatement("update stock_bucket", "remaining_quantity");
            assertThat(result.get(10, TimeUnit.SECONDS)).isEqualTo(Retry.CONTENTION);
            lockClaim(checker, pending.requestId());
            checker.rollback();
            assertThat(row(pending.requestId()).status()).isEqualTo(ClaimStatus.PENDING);
            assertThat(bucketBalances(activityId)).containsExactly(1L);
            assertConservation(activityId, 0);
            holder.rollback();
        }
        assertThat(grants.grantCoupon(pending.requestId())).isInstanceOf(Granted.class);
        assertConservation(activityId, 1);
    }

    /**
     * 使用真实提交与回滚模拟相同的确认丢失。按同一申请号查回或重做后，库存和券均正确。
     */
    @Test
    void resolvesBothActualOutcomesAfterLostGrantCommitConfirmation() {
        long activityId = publishOpen(2, 1, WINDOW_END);
        ClaimReservation committed = pending(activityId, 100);
        ClaimReservation rolledBack = pending(activityId, 101);

        dataSource.faultOnNextTransaction(Fault.COMMITTED_WITHOUT_ACK);
        assertThat(grants.grantCoupon(committed.requestId())).isEqualTo(Retry.COMMIT_UNKNOWN);
        long committedCoupon = coupons.findByClaimRequest(committed.requestId()).orElseThrow().id();
        assertThat(grants.grantCoupon(committed.requestId()))
                .isEqualTo(new Granted(committed, committedCoupon, false));
        assertConservation(activityId, 1);

        dataSource.faultOnNextTransaction(Fault.ROLLED_BACK_WITHOUT_ACK);
        assertThat(grants.grantCoupon(rolledBack.requestId())).isEqualTo(Retry.COMMIT_UNKNOWN);
        assertThat(row(rolledBack.requestId()).status()).isEqualTo(ClaimStatus.PENDING);
        assertConservation(activityId, 1);
        assertThat(((Granted) grants.grantCoupon(rolledBack.requestId())).firstCompletion()).isTrue();
        assertConservation(activityId, 2);
    }

    /**
     * 模拟成功状态的条件更新未命中，证明已经执行的扣桶与插券均不会提交。
     */
    @Test
    void rollsBackNewCouponAndStockIfPendingTransitionDoesNotMatch() {
        long activityId = publishOpen(1, 1, WINDOW_END);
        ClaimReservation pending = pending(activityId, 100);
        probe.on(ClaimRequestMapper.class, "markSucceeded", operation -> 0);
        try {
            assertThat(grants.grantCoupon(pending.requestId())).isEqualTo(Retry.CONTENTION);
            assertThat(row(pending.requestId()).status()).isEqualTo(ClaimStatus.PENDING);
            assertThat(coupons.findByClaimRequest(pending.requestId())).isEmpty();
            assertThat(bucketBalances(activityId)).containsExactly(1L);
        } finally {
            probe.clear();
        }
        assertThat(grants.grantCoupon(pending.requestId())).isInstanceOf(Granted.class);
        assertConservation(activityId, 1);
    }

    /**
     * 通过发布服务建立领用窗口相同的活动，再为本测试开启第一版。
     *
     * @param quantity 初始发行数量
     * @param bucketCount 活动桶数
     * @param cutoff 领用窗口的截止时刻
     * @return 已提交的活动编号
     */
    private long publishOpen(long quantity, int bucketCount, Instant cutoff) {
        TimeWindow window = new TimeWindow(WINDOW_START, cutoff);
        return publishOpen(quantity, bucketCount, window, window);
    }

    /**
     * 发布具备指定领取和用券窗口的活动。
     *
     * @param quantity 初始发行数量
     * @param bucketCount 活动桶数
     * @param claimWindow 领取资格窗口
     * @param useWindow 发券复核时使用的有效期
     * @return 已提交并在测试中置为开放的活动编号
     */
    private long publishOpen(long quantity, int bucketCount, TimeWindow claimWindow, TimeWindow useWindow) {
        ActivityConfiguration configuration = new ActivityConfiguration("发券测试", 500, quantity, bucketCount,
                claimWindow, useWindow);
        Published published = (Published) publications.publish(new PublishActivityCommand(1001,
                UUID.randomUUID().toString(), configuration, ARRIVED_AT));
        jdbc.update("UPDATE coupon_activity SET entry_state = 'OPEN', redis_server_id = ? WHERE id = ?",
                REDIS_SERVER_ID, published.activityId());
        return published.activityId();
    }

    /**
     * 构造一笔可信预占并令受理事务实际提交待处理行。
     *
     * @param activityId 已开放活动编号
     * @param userId 本次受理对应的用户
     * @return 用于后续发券及查回的原预占
     */
    private ClaimReservation pending(long activityId, long userId) {
        UUID requestId = UUID.randomUUID();
        ClaimReservation reservation = new ClaimReservation(activityId, 1, userId, requestId);
        assertThat(registration.accept(new SubmitClaimCommand(userId, activityId, requestId, ARRIVED_AT, false),
                reservation, REDIS_SERVER_ID)).isEqualTo(new Registered(
                        new ClaimDetails(requestId, activityId, ClaimStatus.PENDING, null, null), true));
        return reservation;
    }

    /**
     * 在独立事务尝试指定的桶，供测试准备合法库存变化及同步唯一键竞争。
     *
     * @param reservation 已接受的原预占
     * @param bucketNo 本轮指定的桶号
     * @return 实际事务返回的结果
     */
    private CouponGrantResult transact(ClaimReservation reservation, int bucketNo) {
        return transactions.tryBucket(reservation.requestId(), bucketNo).orElseThrow();
    }

    /**
     * 在事务外按全局号读到已提交的申请。
     *
     * @param requestId 本用例已提交的申请号
     * @return 主库中的申请记录
     */
    private ClaimRequest row(UUID requestId) {
        return requests.findById(requestId).orElseThrow();
    }

    /**
     * 从主库读取按桶号排列的实际余额。
     *
     * @param activityId 已发布活动编号
     * @return 所有库存桶的余额
     */
    private List<Long> bucketBalances(long activityId) {
        return jdbc.queryForList(
                "SELECT remaining_quantity FROM stock_bucket WHERE activity_id = ? ORDER BY bucket_no", Long.class,
                activityId);
    }

    /**
     * 在同一一致性读中核对活动总量、余额及已发券，统计被核销前后的券都适用。
     *
     * @param activityId 需要核对的活动
     * @param expectedCoupons 本用例预期的已发数量
     */
    private void assertConservation(long activityId, long expectedCoupons) {
        var snapshot = jdbc.queryForMap("""
                SELECT a.total_quantity AS total,
                       (SELECT SUM(b.remaining_quantity) FROM stock_bucket b WHERE b.activity_id = a.id) AS remaining,
                       (SELECT COUNT(*) FROM user_coupon c WHERE c.activity_id = a.id) AS issued
                FROM coupon_activity a
                WHERE a.id = ?
                """, activityId);
        long issued = ((Number) snapshot.get("issued")).longValue();
        assertThat(issued).isEqualTo(expectedCoupons);
        assertThat(((Number) snapshot.get("remaining")).longValue() + issued)
                .isEqualTo(((Number) snapshot.get("total")).longValue());
    }

    /**
     * 对两个操作同时放行，在各自真实事务结束后收集结果。
     *
     * @param first 第一份发券操作
     * @param second 第二份发券操作
     * @return 依提交给执行器的次序返回两个结果
     * @throws Exception 开始同步、SQL 执行或收集结果失败
     */
    private List<CouponGrantResult> race(Callable<CouponGrantResult> first, Callable<CouponGrantResult> second)
            throws Exception {
        CyclicBarrier start = new CyclicBarrier(2);
        try (var workers = Executors.newVirtualThreadPerTaskExecutor()) {
            Future<CouponGrantResult> a = workers.submit(() -> {
                start.await(4, TimeUnit.SECONDS);
                return first.call();
            });
            Future<CouponGrantResult> b = workers.submit(() -> {
                start.await(4, TimeUnit.SECONDS);
                return second.call();
            });
            return List.of(a.get(12, TimeUnit.SECONDS), b.get(12, TimeUnit.SECONDS));
        }
    }

    /**
     * 使用相同账号另开独立数据库会话。
     *
     * @return 需要测试释放的原生 JDBC 连接
     * @throws SQLException 隔离主库连接失败
     */
    private Connection independentConnection() throws SQLException {
        return DriverManager.getConnection(MYSQL.getJdbcUrl(), MYSQL.getUsername(), MYSQL.getPassword());
    }

    /**
     * 在测试事务中立即锁住指定申请，锁已被意外持有时由 MySQL 报错。
     *
     * @param connection 持锁方已经打开事务的独立连接
     * @param requestId 本次需要控制的原号
     * @throws SQLException 锁定读取未完成或申请被其他事务锁住
     */
    private void lockClaim(Connection connection, UUID requestId) throws SQLException {
        try (var statement = connection.prepareStatement(
                "SELECT request_id FROM claim_request WHERE request_id = UUID_TO_BIN(?) FOR UPDATE NOWAIT")) {
            statement.setString(1, requestId.toString());
            try (var rows = statement.executeQuery()) {
                assertThat(rows.next()).isTrue();
            }
        }
    }

    /**
     * 独立锁住活动的 0 号桶，直到持锁事务提交或回滚。
     *
     * @param connection 持锁方的独立事务连接
     * @param activityId 库存桶所属活动
     * @throws SQLException 库存锁定查询失败
     */
    private void lockBucket(Connection connection, long activityId) throws SQLException {
        try (var statement = connection.prepareStatement(
                "SELECT bucket_no FROM stock_bucket WHERE activity_id = ? AND bucket_no = 0 FOR UPDATE")) {
            statement.setLong(1, activityId);
            try (var rows = statement.executeQuery()) {
                assertThat(rows.next()).isTrue();
            }
        }
    }

    /**
     * 从独立会话读取 MySQL 的当前 UTC 时刻。
     *
     * @return 与库内发券资格判定相同的时钟时刻
     */
    private Instant databaseTime() {
        return jdbc.queryForObject("SELECT UTC_TIMESTAMP(6)", LocalDateTime.class).toInstant(ZoneOffset.UTC);
    }

    /**
     * 保留持有的行锁，直到数据库时钟到达已设置的截止时刻。
     *
     * @param cutoff 本用例预先保存的用券截止时间
     */
    private void awaitCutoff(Instant cutoff) {
        await().atMost(Duration.ofSeconds(5)).until(() -> !databaseTime().isBefore(cutoff));
    }

    /**
     * 从独立连接观察真实 MySQL 已开始执行目标锁定语句。
     *
     * @param first SQL 的首个识别片段，小写
     * @param second SQL 的另一个识别片段，小写
     */
    private void awaitStatement(String first, String second) {
        await().atMost(Duration.ofSeconds(3)).until(() -> jdbc.queryForList(
                "SELECT INFO FROM information_schema.processlist WHERE ID <> CONNECTION_ID() AND DB = DATABASE() AND INFO IS NOT NULL",
                String.class).stream().map(sql -> sql.toLowerCase(Locale.ROOT))
                .anyMatch(sql -> sql.contains(first) && sql.contains(second)));
    }

    /**
     * 安装真实数据库连接池及测试所需的提交和竞争探针。
     */
    @TestConfiguration(proxyBeanMethods = false)
    static class Fixtures {

        /**
         * 由 Spring 创建当前测试类的数据库配置。
         */
        Fixtures() {
        }

        /**
         * 连接隔离主库并沿用项目对普通池的锁等待配置。
         *
         * @param environment Spring 应用配置
         * @return 带受控提交故障的普通池
         */
        @Bean
        TransactionTestDataSource testDataSource(Environment environment) {
            HikariDataSource pool = new HikariDataSource();
            pool.setJdbcUrl(MYSQL.getJdbcUrl());
            pool.setUsername(MYSQL.getUsername());
            pool.setPassword(MYSQL.getPassword());
            Binder.get(environment).bind("spring.datasource.hikari", Bindable.ofInstance(pool));
            return new TransactionTestDataSource(pool);
        }

        /**
         * 为真实的 SQL 执行设置测试同步点。
         *
         * @return 仅在当前测试配置内启用的探针
         */
        @Bean
        ClaimSqlProbe claimSqlProbe() {
            return new ClaimSqlProbe();
        }
    }
}
