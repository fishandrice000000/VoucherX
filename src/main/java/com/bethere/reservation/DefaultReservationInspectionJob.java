package com.bethere.reservation;

import java.time.Clock;
import java.time.Instant;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.dao.DataAccessException;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import com.bethere.session.SessionEntryService;
import com.bethere.session.SessionVersion;
import com.bethere.purchase.PurchaseFailureReason;
import com.bethere.purchase.PurchaseSubmissionService;
import com.bethere.purchase.PurchaseSubmissionResult;
import com.bethere.purchase.SubmitPurchaseCommand;
import com.bethere.purchase.PurchaseRequest;
import com.bethere.purchase.PurchaseRequestMapper;
import com.bethere.common.ResultUnavailableException;
import com.bethere.reservation.RedisReservationStore.DueReservation;

/** 按主库原号处理到期占用。延期只推进 Redis 的检查分数，主库补发由独立任务负责。 */
@Component
final class DefaultReservationInspectionJob implements ReservationInspectionJob {
    /** 记录保留待核查的原版本与申请号。 */
    private static final Logger LOGGER = LoggerFactory.getLogger(DefaultReservationInspectionJob.class);

    /** 原版占用与巡检索引。 */
    private final RedisReservationStore reservations;
    /** 点查全局申请号的主库 Mapper。 */
    private final PurchaseRequestMapper requests;
    /** 前台与巡检共用的主库登记及提交后首投。 */
    private final PurchaseSubmissionService submission;
    /** 正常消费和巡检共用的终态结清。 */
    private final ReservationSettlementService settlement;
    /** 持久暂停发现差异的原版本。 */
    private final SessionEntryService entries;
    /** Redis 启用标志和再次巡检的间隔配置。 */
    private final RedisPurchaseProperties properties;
    /** 本轮到期和延期的时钟。 */
    private final Clock clock;
    /** 同步发送已确认后只告警，不凭超时再次发送。 */
    private final java.time.Duration alertAge;
    /** 自动巡检每轮上限。 */
    private final int batchSize;

    /**
     * 装配巡检的证据读取、受理核实和原版结清。
     * @param reservations Redis 原版占用
     * @param requests 全局申请号 Mapper
     * @param submission 受理与首投入口
     * @param settlement 主库终态结清
     * @param entries 场次暂停入口
     * @param properties Redis 配置及检查间隔
     * @param clock 调度时钟
     * @param delivery 已确认申请超龄告警配置
     * @param batchSize 自动巡检的单轮正整数上限
     * @throws IllegalArgumentException 批量不是正整数
     */
    DefaultReservationInspectionJob(RedisReservationStore reservations, PurchaseRequestMapper requests,
            PurchaseSubmissionService submission, ReservationSettlementService settlement,
            SessionEntryService entries,
            RedisPurchaseProperties properties, Clock clock,
            com.bethere.order.lock.LockDeliveryProperties delivery,
            @Value("${bethere.purchase.inspection-batch}") int batchSize) {
        if (batchSize < 1) {
            throw new IllegalArgumentException("预占巡检批量须为正数");
        }
        this.reservations = reservations;
        this.requests = requests;
        this.submission = submission;
        this.settlement = settlement;
        this.entries = entries;
        this.properties = properties;
        this.clock = clock;
        this.batchSize = batchSize;
        this.alertAge = delivery.pendingAlertAge();
    }

    /** 一轮完成并等待配置的间隔后继续自动巡检。 */
    @Scheduled(fixedDelayString = "${bethere.purchase.inspection-scan-delay}", initialDelayString = "${bethere.purchase.inspection-scan-delay}")
    void scan() {
        if (properties.enabled()) {
            inspectDue(clock.instant(), batchSize);
        }
    }

    /**
     * 读取一轮到期占用和异常版本。某场次异常时保留原证据并继续处理本轮其他条目。
     * @param now 本轮到期截止时间
     * @param limit 本轮检查上限
     */
    @Override
    public void inspectDue(Instant now, int limit) {
        try {
            var batch = reservations.findDue(now, limit);
            for (SessionVersion version : batch.untrustedVersions()) {
                try {
                    entries.invalidateContinuity(version);
                } catch (ResultUnavailableException | DataAccessException failure) {
                    LOGGER.atWarn().addKeyValue("version", version).setCause(failure).log("待重新核查预占版本");
                }
            }
            for (DueReservation due : batch.due()) {
                inspect(due, now);
            }
        } catch (ResultUnavailableException failure) {
            LOGGER.atWarn().setCause(failure).log("未取得本轮预占巡检目录");
        }
    }

    /**
     * 按全局申请号裁决一个可信到期成员。主库暂不可读时保留占用并延后复查。
     * @param due 原占用与同一脚本确认的实例
     * @param now 本轮到期截止时间
     */
    private void inspect(DueReservation due, Instant now) {
        PurchaseReservation reservation = due.reservation();
        try {
            PurchaseRequest purchase = requests.findById(reservation.requestId()).orElse(null);
            if (purchase == null) {
                if (due.arrivedAt() == null) {
                    LOGGER.atWarn().addKeyValue("reservation", reservation).log("原始到达时间缺损，保留原占用");
                } else {
                    var command = new SubmitPurchaseCommand(reservation.userId(), reservation.sessionId(),
                            reservation.requestId(), due.arrivedAt(), true);
                    var result = submission.register(command, reservation, due.redisServerId());
                    if (result instanceof PurchaseSubmissionResult.Recorded
                            && !now.isBefore(due.arrivedAt().plus(alertAge))) {
                        LOGGER.atWarn().addKeyValue("event", "lock_pending_overdue")
                                .addKeyValue("reservation", reservation).log("受理已确认，仍在等待原号裁决或死信恢复");
                    }
                    if (result == PurchaseSubmissionResult.Problem.REQUEST_CONFLICT) {
                        entries.pauseForInspection(
                                new SessionVersion(reservation.sessionId(), reservation.reservationVersion()));
                    }
                }
                postpone(due, now);
                return;
            }
            if (!purchase.reservation().equals(reservation)) {
                LOGGER.atWarn().addKeyValue("reservation", reservation).log("原号在主库的归属不同，交场次核查");
                entries.pauseForInspection(
                        new SessionVersion(reservation.sessionId(), reservation.reservationVersion()));
                postpone(due, now);
                return;
            }
            settlement.settle(reservation, purchase);
            if (purchase.failureReason() == PurchaseFailureReason.SOLD_OUT) {
                postpone(due, now);
            }
        } catch (ResultUnavailableException | DataAccessException failure) {
            LOGGER.atWarn().addKeyValue("reservation", reservation).setCause(failure).log("保留原占用等待下轮核查");
            postpone(due, now);
        }
    }

    /**
     * 按原实例和完整归属推迟已有条目的下次巡检时刻。
     * @param due 原占用证据
     * @param now 本轮到期截止时间
     */
    private void postpone(DueReservation due, Instant now) {
        try {
            reservations.postponeIfHeld(due, now.plus(properties.inspectionDelay()));
        } catch (ResultUnavailableException failure) {
            LOGGER.atWarn().addKeyValue("reservation", due.reservation()).setCause(failure).log("保留巡检成员原时间");
        }
    }
}
