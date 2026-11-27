package com.voucherx.audit;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.dao.DataAccessException;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.TransactionException;
import org.springframework.transaction.support.TransactionTemplate;

import com.voucherx.audit.ActivityAuditMapper.Discrepancy;
import com.voucherx.audit.ActivityAuditMapper.StockBalance;
import com.voucherx.observation.ClaimPipelineMetrics;
import com.voucherx.observation.ClaimPipelineMetrics.OperationalEvent;

/** 在普通池轮转核账，单场超时后继续推进到下一场。 */
@Component
final class MySqlActivityAuditJob implements ActivityAuditJob {

    /** 保存核账差异、覆盖状态及各步骤耗时。 */
    private static final Logger LOGGER = LoggerFactory.getLogger(MySqlActivityAuditJob.class);
    /** 每场差异中保存供定位的最多样本数。 */
    private static final int SAMPLES = 32;
    /** 活动选择及核账查询。 */
    private final ActivityAuditMapper mapper;
    /** 一场活动使用的一次主库只读事务。 */
    private final TransactionTemplate snapshot;
    /** 为完整覆盖及超期告警定时。 */
    private final Clock clock;
    /** 是否调度后台核账。 */
    private final boolean enabled;
    /** 同一场无完整核账可以接受的最长时间。 */
    private final Duration coverageLimit;
    /** 核账耗时和告警的计量入口。 */
    private final ClaimPipelineMetrics metrics;
    /** 进程内记录的活动覆盖和告警状态。 */
    private final Map<Long, Coverage> coverage = new HashMap<>();
    /** 当前处理过的活动号，零表示从头开始。 */
    private long cursor;
    /** 最近一轮从头开始轮转的时刻。 */
    private Instant rotationStarted;
    /** 当前轮转是否已报告覆盖容量不足。 */
    private boolean rotationOverdue;

    /**
     * 创建普通池的独立只读可重复读事务，并设置场次预算。
     * @param mapper 类型化核账查询
     * @param manager 普通池事务管理器
     * @param clock UTC 时钟
     * @param enabled 是否开启轮转
     * @param timeoutSeconds 单场事务限时秒数
     * @param coverageLimit 两次完整核查之间允许的最长时间
     * @param metrics 核账指标
     * @throws IllegalArgumentException 事务或覆盖时限无效
     */
    MySqlActivityAuditJob(ActivityAuditMapper mapper, PlatformTransactionManager manager, Clock clock,
            @Value("${voucherx.audit.enabled}") boolean enabled,
            @Value("${voucherx.audit.transaction-timeout-seconds}") int timeoutSeconds,
            @Value("${voucherx.audit.coverage-limit}") Duration coverageLimit, ClaimPipelineMetrics metrics) {
        if (timeoutSeconds < 1 || !coverageLimit.isPositive()) {
            throw new IllegalArgumentException("无效的核账时间预算");
        }
        this.mapper = mapper;
        this.clock = clock;
        this.enabled = enabled;
        this.coverageLimit = coverageLimit;
        this.metrics = metrics;
        snapshot = new TransactionTemplate(manager);
        snapshot.setReadOnly(true);
        snapshot.setIsolationLevel(TransactionDefinition.ISOLATION_REPEATABLE_READ);
        snapshot.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
        snapshot.setTimeout(timeoutSeconds);
    }

    /** 每次尝试一场。游标在核对前先前移，出错的活动留到下轮重查。 */
    @Scheduled(fixedDelayString = "${voucherx.audit.scan-delay}")
    synchronized void scan() {
        if (!enabled) {
            return;
        }
        Instant now = clock.instant();
        if (rotationStarted == null) {
            rotationStarted = now;
        }
        if (!rotationOverdue && !now.isBefore(rotationStarted.plus(coverageLimit))) {
            rotationOverdue = true;
            LOGGER.atWarn().addKeyValue("event", "audit_rotation_overdue").addKeyValue("after_activity_id", cursor)
                    .log("活动核账轮转超过覆盖时限");
        }
        try {
            var next = mapper.findNextActivity(cursor);
            if (next.isEmpty()) {
                if (rotationOverdue) {
                    LOGGER.atInfo().addKeyValue("event", "audit_rotation_completed").log("已走完超期的核账轮转");
                }
                rotationOverdue = false;
                rotationStarted = now;
                cursor = 0;
                return;
            }
            cursor = next.orElseThrow();
            audit(cursor);
        } catch (DataAccessException failure) {
            LOGGER.atWarn().setCause(failure).log("无法查找下一场核账活动");
        }
    }

    /**
     * 执行逐笔和库存检查。完整事务结束前保留上一份覆盖和差异记录。
     * @param activityId 本轮活动主键
     */
    @Override
    public synchronized void audit(long activityId) {
        Coverage record = coverage.computeIfAbsent(activityId, ignored -> new Coverage(clock.instant()));
        record.checkCoverage(activityId, clock.instant(), coverageLimit);
        long started = System.nanoTime();
        String[] stage = { "snapshot" };
        try {
            Report report = snapshot.execute(status -> {
                stage[0] = "claims_and_coupons";
                var differences = mapper.compareClaimsAndCoupons(activityId, SAMPLES);
                stage[0] = "stock";
                var stock = mapper.readStockBalance(activityId).orElse(null);
                stage[0] = "finish";
                return new Report(differences, stock);
            });
            if (report != null && report.stock() != null) {
                record.complete(activityId, clock.instant(), report);
                metrics.recordBackground("activity_audit", true, Duration.ofNanos(System.nanoTime() - started));
                LOGGER.atDebug().addKeyValue("event", "audit_complete").addKeyValue("activity_id", activityId)
                        .addKeyValue("elapsed_nanos", System.nanoTime() - started)
                        .addKeyValue("granted_quantity", report.stock().grantedQuantity()).log("核账快照读取完成");
            } else {
                coverage.remove(activityId);
            }
        } catch (DataAccessException | TransactionException failure) {
            metrics.recordBackground("activity_audit", false, Duration.ofNanos(System.nanoTime() - started));
            LOGGER.atWarn().addKeyValue("event", "audit_incomplete").addKeyValue("activity_id", activityId)
                    .addKeyValue("stage", stage[0]).addKeyValue("elapsed_nanos", System.nanoTime() - started)
                    .setCause(failure).log("核账中断，保留上次完整覆盖时间");
            record.checkCoverage(activityId, clock.instant(), coverageLimit);
        }
    }

    /**
     * 单场完整快照的核查结果。
     * @param differences 逐笔差异样本
     * @param stock 库存和累计发券数
     */
    private record Report(List<Discrepancy> differences, StockBalance stock) {
    }

    /** 保存单场最近完整核对以及差异和覆盖告警的状态。 */
    private final class Coverage {

        /** 第一次看到该活动的时间，之前的覆盖未知。 */
        private final Instant firstSeen;
        /** 最近完整核对的结束时刻，尚无完整结果时为空。 */
        private Instant lastComplete;
        /** 已发出覆盖超期告警且未恢复。 */
        private boolean overdue;
        /** 上一次完整核对留下的差异样本与库存总量。 */
        private Report lastDifference;

        /**
         * 起算本进程的覆盖预算。
         * @param firstSeen 进程首次看到活动的时刻
         */
        Coverage(Instant firstSeen) {
            this.firstSeen = firstSeen;
        }

        /**
         * 首次超期时记录活动和完整覆盖证据。
         * @param activityId 当前活动主键
         * @param now 检查时刻
         * @param limit 最大覆盖间隔
         */
        void checkCoverage(long activityId, Instant now, Duration limit) {
            Instant reference = lastComplete == null ? firstSeen : lastComplete;
            if (!overdue && !now.isBefore(reference.plus(limit))) {
                overdue = true;
                metrics.recordEvent(OperationalEvent.AUDIT_COVERAGE_OVERDUE);
                LOGGER.atWarn().addKeyValue("event", "audit_coverage_overdue").addKeyValue("activity_id", activityId)
                        .addKeyValue("last_complete", lastComplete).log("活动核账覆盖超期");
            }
        }

        /**
         * 推进完整覆盖时间并记录差异首次发现、变化或恢复。
         * @param activityId 本轮活动主键
         * @param now 两项核对均完成的时间
         * @param report 本次同一快照的结果
         */
        void complete(long activityId, Instant now, Report report) {
            lastComplete = now;
            if (overdue) {
                metrics.recordEvent(OperationalEvent.AUDIT_COVERAGE_RESTORED);
                LOGGER.atInfo().addKeyValue("event", "audit_coverage_restored").addKeyValue("activity_id", activityId)
                        .log("活动已恢复完整核查");
                overdue = false;
            }
            if (report.stock().balanced() && report.differences().isEmpty()) {
                if (lastDifference != null) {
                    metrics.recordEvent(OperationalEvent.AUDIT_DIFFERENCE_RESOLVED);
                    LOGGER.atInfo().addKeyValue("event", "audit_difference_resolved")
                            .addKeyValue("activity_id", activityId).log("最新完整快照已无原核账差异");
                }
                lastDifference = null;
            } else if (!report.equals(lastDifference)) {
                if (lastDifference == null) {
                    metrics.recordEvent(OperationalEvent.AUDIT_DIFFERENCE);
                }
                logDifferences(activityId, report);
                lastDifference = report;
            }
        }

        /**
         * 记录每类差异的定位号和期望、实际值。
         * @param activityId 正在核查的活动
         * @param report 包含差异的完整报告
         */
        private void logDifferences(long activityId, Report report) {
            if (!report.differences().isEmpty()) {
                LOGGER.atError().addKeyValue("event", "audit_claim_coupon_difference")
                        .addKeyValue("activity_id", activityId)
                        .addKeyValue("difference_count", report.differences().getFirst().discrepancyCount())
                        .log("申请与用户券存在核账差异");
                for (Discrepancy item : report.differences()) {
                    LOGGER.atError().addKeyValue("event", "audit_claim_coupon_sample")
                            .addKeyValue("activity_id", activityId).addKeyValue("claim_request_id", item.requestId())
                            .addKeyValue("coupon_id", item.couponId()).addKeyValue("expected", item.expected())
                            .addKeyValue("actual", item.actual()).log("申请与用户券核账差异样本");
                }
            }
            StockBalance stock = report.stock();
            if (!stock.balanced()) {
                LOGGER.atError().addKeyValue("event", "audit_stock_difference").addKeyValue("activity_id", activityId)
                        .addKeyValue("expected_quantity", stock.totalQuantity())
                        .addKeyValue("remaining_quantity", stock.remainingQuantity())
                        .addKeyValue("granted_quantity", stock.grantedQuantity())
                        .addKeyValue("bucket_no", stock.minimumBucketNo())
                        .addKeyValue("bucket_quantity", stock.minimumBucketQuantity()).log("活动库存核账差异");
            }
        }
    }
}
