package com.voucherx.claim;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Duration;
import java.time.Instant;
import java.util.UUID;

import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.jdbc.core.JdbcTemplate;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mysql.MySQLContainer;

import com.voucherx.VoucherXApplication;
import com.voucherx.activity.ActivityConfiguration;
import com.voucherx.activity.ActivityPublicationService;
import com.voucherx.activity.PublishActivityCommand;
import com.voucherx.activity.PublishActivityResult.Published;
import com.voucherx.activity.TimeWindow;
import com.voucherx.common.ResultUnavailableException;
import com.voucherx.coupon.UserCoupon;
import com.voucherx.coupon.UserCouponMapper;
import com.voucherx.reservation.ClaimReservation;
import com.zaxxer.hikari.HikariDataSource;

/**
 * 在真实主库验证升级、受理数据与状态查回。每个测试使用独立的活动及申请数据。
 */
@SpringBootTest(classes = { VoucherXApplication.class,
        ClaimProcessingIT.Fixtures.class }, webEnvironment = SpringBootTest.WebEnvironment.NONE)
@Testcontainers
final class ClaimProcessingIT {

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
                String.class)).containsExactly("1", "2");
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
         * @return 本套组件测试使用的隔离数据源
         */
        @Bean
        HikariDataSource testDataSource() {
            HikariDataSource pool = new HikariDataSource();
            pool.setJdbcUrl(MYSQL.getJdbcUrl());
            pool.setUsername(MYSQL.getUsername());
            pool.setPassword(MYSQL.getPassword());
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
            return pool;
        }
    }
}
