package com.voucherx.audit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicReference;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mysql.MySQLContainer;

import com.voucherx.observation.ClaimPipelineMetrics;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import org.slf4j.LoggerFactory;

/** 使用真实主库验证核账方向、库存差异和快照隔离。 */
@Testcontainers
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.NONE)
final class ActivityAuditIT {

    /** 独立 MySQL 快照及校验数据。 */
    @Container
    private static final MySQLContainer MYSQL = new MySQLContainer("mysql:8.0");

    /** 核账查询的正式 Mapper。 */
    @Autowired
    private ActivityAuditMapper mapper;
    /** 容器内独立验证 SQL。 */
    @Autowired
    private JdbcTemplate jdbc;
    /** 普通池事务管理器。 */
    @Autowired
    private PlatformTransactionManager transactions;
    /** 实际核账任务。 */
    @Autowired
    private ActivityAuditJob audit;
    /** 两项核账任务的真实指标实例。 */
    @Autowired
    private ClaimPipelineMetrics metrics;

    /** 由 JUnit 创建测试。 */
    ActivityAuditIT() {
    }

    /**
     * 配置隔离的普通连接池。
     * @param registry 测试动态属性
     */
    @DynamicPropertySource
    static void database(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", MYSQL::getJdbcUrl);
        registry.add("spring.datasource.username", MYSQL::getUsername);
        registry.add("spring.datasource.password", MYSQL::getPassword);
    }

    /** 定位成功缺券、来源未成功、错活动和一张库存差额。 */
    @Test
    void findsMissingExtraAndWrongActivityWithStockDifference() {
        long activity = 100;
        createActivity(activity);
        createActivity(101);
        UUID missing = insertClaim(activity, 1, "SUCCEEDED");
        UUID extra = insertClaim(activity, 2, "PENDING");
        UUID misplaced = insertClaim(101, 3, "SUCCEEDED");
        insertCoupon(1001, extra, activity, 2);
        insertCoupon(1002, misplaced, activity, 3);
        jdbc.update("UPDATE stock_bucket SET remaining_quantity = 7 WHERE activity_id = ?", activity);

        assertThat(mapper.compareClaimsAndCoupons(activity, 32))
                .hasSize(3).allMatch(item -> item.discrepancyCount() == 3)
                .anyMatch(item -> item.requestId().equals(missing) && item.couponId() == null)
                .anyMatch(item -> item.requestId().equals(extra) && item.actual().startsWith("PENDING"))
                .anyMatch(item -> item.requestId().equals(misplaced) && item.actual().contains("activity=101"));
        assertThat(mapper.compareClaimsAndCoupons(101, 1)).singleElement()
                .satisfies(item -> assertThat(item.couponId()).isEqualTo(1002L));

        var logger = (Logger) LoggerFactory.getLogger(MySqlActivityAuditJob.class);
        var events = new ListAppender<ILoggingEvent>();
        events.start();
        logger.addAppender(events);
        try {
            audit.audit(activity);
            assertThat(events.list).anyMatch(event -> event.getFormattedMessage().equals("活动库存核账差异"));
            assertThat(events.list).filteredOn(event -> event.getFormattedMessage().equals("申请与用户券核账差异样本"))
                    .hasSize(3);
        } finally {
            logger.detachAppender(events);
            events.stop();
        }
    }

    /**
     * 在第一条读取之后提交发券，第二条读取仍使用原快照。
     * @throws Exception 注入事务无法在限定时间提交
     */
    @Test
    void readsBothChecksInTheSameSnapshotWhileAGrantCommits() throws Exception {
        long activity = 102;
        createActivity(activity);
        UUID request = insertClaim(activity, 1, "PENDING");
        var probe = mock(ActivityAuditMapper.class);
        try (var writer = Executors.newSingleThreadExecutor()) {
            doAnswer(call -> {
                var result = mapper.compareClaimsAndCoupons(activity, 32);
                writer.submit(() -> new TransactionTemplate(transactions).executeWithoutResult(status -> {
                    jdbc.update("UPDATE stock_bucket SET remaining_quantity = 9 WHERE activity_id = ?", activity);
                    insertCoupon(1003, request, activity, 1);
                    jdbc.update("""
                            UPDATE claim_request SET status = 'SUCCEEDED', next_retry_at = NULL, completed_at = 5
                            WHERE request_id = UNHEX(?)
                            """, hex(request));
                })).get(3, TimeUnit.SECONDS);
                return result;
            }).when(probe).compareClaimsAndCoupons(activity, 32);
            doAnswer(call -> {
                var balance = mapper.readStockBalance(activity);
                assertThat(balance.orElseThrow().remainingQuantity()).isEqualByComparingTo("10");
                assertThat(balance.orElseThrow().grantedQuantity()).isZero();
                return balance;
            }).when(probe).readStockBalance(activity);
            var instrumented = new MySqlActivityAuditJob(probe, transactions, Clock.systemUTC(), false, 3,
                    Duration.ofMinutes(10), metrics);
            instrumented.audit(activity);
        }
        assertThat(mapper.readStockBalance(activity).orElseThrow().grantedQuantity()).isEqualTo(1);
        assertThat(mapper.readStockBalance(activity).orElseThrow().remainingQuantity()).isEqualByComparingTo("9");
    }

    /** 一场真实查询超时后继续核对另一场，重复超时触发单独的覆盖告警。 */
    @Test
    void recordsCoverageAfterTimeoutAndContinuesTheRotation() {
        long stalled = 103;
        long healthy = 104;
        createActivity(stalled);
        createActivity(healthy);
        var probe = mock(ActivityAuditMapper.class);
        var now = new AtomicReference<>(Instant.parse("2026-11-28T00:00:00Z"));
        var clock = mock(Clock.class);
        when(clock.instant()).thenAnswer(call -> now.get());
        when(probe.findNextActivity(0)).thenReturn(Optional.of(stalled));
        when(probe.findNextActivity(stalled)).thenReturn(Optional.of(healthy));
        when(probe.findNextActivity(healthy)).thenReturn(Optional.empty());
        when(probe.compareClaimsAndCoupons(stalled, 32)).thenAnswer(call -> {
            jdbc.queryForObject("SELECT SLEEP(4)", Integer.class);
            return mapper.compareClaimsAndCoupons(stalled, 32);
        });
        when(probe.compareClaimsAndCoupons(healthy, 32))
                .thenAnswer(call -> mapper.compareClaimsAndCoupons(healthy, 32));
        when(probe.readStockBalance(healthy)).thenAnswer(call -> mapper.readStockBalance(healthy));

        var logger = (Logger) LoggerFactory.getLogger(MySqlActivityAuditJob.class);
        var events = new ListAppender<ILoggingEvent>();
        events.start();
        logger.addAppender(events);
        try {
            var job = new MySqlActivityAuditJob(probe, transactions, clock, true, 1, Duration.ofSeconds(2), metrics);
            job.scan();
            job.scan();
            org.mockito.Mockito.verify(probe).readStockBalance(healthy);
            job.scan();
            now.updateAndGet(value -> value.plusSeconds(3));
            job.scan();
            assertThat(events.list).anyMatch(event -> event.getFormattedMessage().equals("活动核账覆盖超期"));
            assertThat(events.list).filteredOn(event -> event.getFormattedMessage().startsWith("核账中断"))
                    .hasSize(2);
        } finally {
            logger.detachAppender(events);
            events.stop();
        }
    }

    /**
     * 插入活动及一个桶作为核账初态。
     * @param activity 独立夹具活动号
     */
    private void createActivity(long activity) {
        jdbc.update("INSERT IGNORE INTO merchant (id, name) VALUES (1, 'audit')");
        jdbc.update("INSERT IGNORE INTO `user` (id, nickname) VALUES (1, 'u1'), (2, 'u2'), (3, 'u3')");
        jdbc.update(
                """
                        INSERT INTO coupon_activity (id, merchant_id, publish_request_no, name, face_value_cents, total_quantity,
                            bucket_count, claim_start, claim_end, use_start, use_end, reservation_version, entry_state)
                        VALUES (?, 1, ?, 'audit', 1, 10, 1, 1, 2, 1, 3, 1, 'REBUILDING')
                        """,
                activity, "audit-" + activity);
        jdbc.update("INSERT INTO stock_bucket (activity_id, bucket_no, remaining_quantity) VALUES (?, 0, 10)",
                activity);
    }

    /**
     * 生成带原号的已登记申请。
     * @param activity 申请活动
     * @param user 申请账号
     * @param status 初始申请状态
     * @return 插入申请的原号
     */
    private UUID insertClaim(long activity, long user, String status) {
        UUID id = UUID.randomUUID();
        jdbc.update("""
                INSERT INTO claim_request (request_id, activity_id, user_id, reservation_version, arrived_at,
                    accepted_at, status, next_retry_at, completed_at)
                VALUES (UNHEX(?), ?, ?, 1, 1, 2, ?, ?, ?)
                """, hex(id), activity, user, status, "PENDING".equals(status) ? 3 : null,
                "SUCCEEDED".equals(status) ? 4 : null);
        return id;
    }

    /**
     * 录入供核账定位的来源券。
     * @param coupon 券号
     * @param request 来源申请号
     * @param activity 券所属活动
     * @param user 券所属账号
     */
    private void insertCoupon(long coupon, UUID request, long activity, long user) {
        jdbc.update("""
                INSERT INTO user_coupon (id, claim_request_id, user_id, activity_id, granted_at)
                VALUES (?, UNHEX(?), ?, ?, 5)
                """, coupon, hex(request), user, activity);
    }

    /**
     * 转换供 SQL UNHEX 解码的申请号文本。
     * @param request 原号
     * @return 不含连字符的十六进制文本
     */
    private static String hex(UUID request) {
        return request.toString().replace("-", "");
    }
}
