package com.voucherx.claim;

import java.time.Clock;
import java.util.Optional;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataAccessException;
import org.springframework.stereotype.Service;

import com.voucherx.activity.CouponActivityMapper;
import com.voucherx.admission.ClaimRateControlJob;
import com.voucherx.common.ResultUnavailableException;
import com.voucherx.coupon.grant.CouponGrantMessage;
import com.voucherx.coupon.grant.CouponGrantProducer;
import com.voucherx.observation.ClaimPipelineMetrics;
import com.voucherx.observation.VoucherMetrics.ClaimEvent;
import com.voucherx.reservation.ClaimReservation;
import com.voucherx.reservation.ClaimReservationResult;
import com.voucherx.reservation.RedisReservationStore;

/** 依次编排主库查回、Redis 预占或核实、主库登记和提交后的首投。 */
@Service
final class DefaultClaimSubmissionService implements ClaimSubmissionService {
    /** 记录请求提交过程中的名额和归属差异。 */
    private static final Logger LOGGER = LoggerFactory.getLogger(DefaultClaimSubmissionService.class);
    /** 读取已提交的同号申请。 */
    private final ClaimQueryService queries;
    /** 按版本和可信预占登记。 */
    private final ClaimRegistrationService registration;
    /** 单节点的预占和核实入口。 */
    private final RedisReservationStore reservations;
    /** 确认入口暂不可用时活动是否存在。 */
    private final CouponActivityMapper activities;
    /** 已确认受理后的首投入口。 */
    private final CouponGrantProducer producer;
    /** 积压保护的最新样本。 */
    private final ClaimRateControlJob admission;
    /** 判断样本有效性的时钟。 */
    private final Clock clock;
    /** 入口事件计数。 */
    private final ClaimPipelineMetrics metrics;

    /**
     * 装配抢券各阶段。
     * @param queries 主库申请查回服务
     * @param registration 主库受理服务
     * @param reservations Redis 操作
     * @param activities 真正的主库活动查询
     * @param producer 首投服务
     * @param admission 积压保护
     * @param clock 服务时钟
     * @param metrics 入口计数
     */
    DefaultClaimSubmissionService(ClaimQueryService queries, ClaimRegistrationService registration,
            RedisReservationStore reservations, CouponActivityMapper activities, CouponGrantProducer producer,
            ClaimRateControlJob admission, Clock clock, ClaimPipelineMetrics metrics) {
        this.queries = queries;
        this.registration = registration;
        this.reservations = reservations;
        this.activities = activities;
        this.producer = producer;
        this.admission = admission;
        this.clock = clock;
        this.metrics = metrics;
    }

    /**
     * 优先回复已提交原号，再按用户意图决定普通预占或只读核实。
     * @param command 本次请求与真实用户归属
     * @return 已提交结果、明确的业务拒绝或待核实原因
     */
    @Override
    public ClaimSubmissionResult submit(SubmitClaimCommand command) {
        try {
            Optional<ClaimDetails> existing = queries.findForSubmission(command.userId(), command.activityId(),
                    command.requestId());
            if (existing.isPresent()) {
                metrics.recordClaim(ClaimEvent.REPLAY);
                return new ClaimSubmissionResult.Recorded(existing.orElseThrow());
            }
        } catch (ClaimRequestConflictException conflict) {
            return ClaimSubmissionResult.Problem.REQUEST_CONFLICT;
        } catch (ResultUnavailableException failure) {
            return ClaimSubmissionResult.Problem.UNAVAILABLE;
        }
        if (command.verifyExistingReservation()) {
            return verify(command);
        }
        boolean allowed = admission.latestSnapshot()
                .filter(snapshot -> !snapshot.paused() && clock.instant().isBefore(snapshot.validUntil())).isPresent();
        return switch (reservations.reserveOrReuse(command, allowed)) {
            case ClaimReservationResult.Held held -> {
                metrics.recordClaim(held.newlyReserved() ? ClaimEvent.NEW_RESERVATION : ClaimEvent.REPLAY);
                yield register(command, held.reservation());
            }
            case ClaimReservationResult.OtherRequestInProgress other ->
                new ClaimSubmissionResult.OtherRequestInProgress(other.existingRequestId());
            case ClaimReservationResult.Problem problem -> reject(command, problem);
        };
    }

    /**
     * 对核实请求只读取原占用。查无、归属冲突与未知按独立结果上报。
     * @param command 原号核实命令
     * @return 核实或受理后的答复
     */
    private ClaimSubmissionResult verify(SubmitClaimCommand command) {
        try {
            Optional<ClaimReservation> held = reservations.findExistingReservation(command.activityId(),
                    command.userId(), command.requestId());
            return held.<ClaimSubmissionResult>map(reservation -> {
                metrics.recordClaim(ClaimEvent.REPLAY);
                return register(command, reservation);
            }).orElse(ClaimSubmissionResult.Problem.RESERVATION_NOT_FOUND);
        } catch (ClaimRequestConflictException conflict) {
            return ClaimSubmissionResult.Problem.REQUEST_CONFLICT;
        } catch (ResultUnavailableException failure) {
            return ClaimSubmissionResult.Problem.OUTCOME_UNKNOWN;
        }
    }

    /**
     * 拿到可信预占才登记，且只为确认首次提交的申请安排首投。
     * @param command 归属已认证的本次提交
     * @param reservation Redis 持有的原版占用
     * @return 主库已知的接受或拒绝原因
     */
    private ClaimSubmissionResult register(SubmitClaimCommand command, ClaimReservation reservation) {
        return switch (registration.accept(command, reservation)) {
            case ClaimRegistrationService.Registered registered -> {
                if (registered.firstAcceptance()) {
                    metrics.recordClaim(ClaimEvent.FIRST_ACCEPTANCE);
                    producer.enqueueFirst(new CouponGrantMessage(command.requestId()));
                }
                yield new ClaimSubmissionResult.Recorded(registered.claim());
            }
            case ClaimRegistrationService.Problem problem -> {
                if (problem == ClaimRegistrationService.Problem.REQUEST_CONFLICT) {
                    LOGGER.atWarn().addKeyValue("reservation", reservation).log("保留与主库归属不符的活跃预占");
                }
                yield problem == ClaimRegistrationService.Problem.ENTRY_CHANGED
                        ? ClaimSubmissionResult.Problem.ENTRY_NOT_READY
                        : ClaimSubmissionResult.Problem.valueOf(problem.name());
            }
        };
    }

    /**
     * 保持各类预占拒绝的业务含义，仅版本不可用时补查活动主键。
     * @param command 本次普通提交
     * @param problem Redis 操作的结果
     * @return 面向入口的结果
     */
    private ClaimSubmissionResult.Problem reject(SubmitClaimCommand command, ClaimReservationResult.Problem problem) {
        return switch (problem) {
            case OVERLOADED -> {
                metrics.recordClaim(ClaimEvent.OVERLOAD_REJECTION);
                yield ClaimSubmissionResult.Problem.BUSY;
            }
            case NO_QUOTA_AVAILABLE -> {
                metrics.recordClaim(ClaimEvent.NO_QUOTA);
                yield ClaimSubmissionResult.Problem.NO_QUOTA_AVAILABLE;
            }
            case BREAKER_OPEN -> {
                metrics.recordClaim(ClaimEvent.BREAKER_REJECTION);
                yield ClaimSubmissionResult.Problem.BUSY;
            }
            case CONNECTION_FAILED -> ClaimSubmissionResult.Problem.BUSY;
            case VERSION_NOT_READY -> missingActivity(command.activityId());
            default -> ClaimSubmissionResult.Problem.valueOf(problem.name());
        };
    }

    /**
     * 区分不存在、已存在但入口未就绪和主库不可核实。
     * @param activityId 请求中的活动号
     * @return 由查主库事实决定的拒绝码
     */
    private ClaimSubmissionResult.Problem missingActivity(long activityId) {
        try {
            return activities.findById(activityId).isPresent() ? ClaimSubmissionResult.Problem.ENTRY_NOT_READY
                    : ClaimSubmissionResult.Problem.ACTIVITY_NOT_FOUND;
        } catch (DataAccessException failure) {
            return ClaimSubmissionResult.Problem.UNAVAILABLE;
        }
    }
}
