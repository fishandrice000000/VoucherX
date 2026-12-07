package com.voucherx.claim;

import java.time.Clock;
import java.util.Optional;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataAccessException;
import org.springframework.stereotype.Service;

import com.voucherx.activity.ActivityEntryRecoveryJob;
import com.voucherx.activity.ActivityEntryState;
import com.voucherx.activity.ActivityVersion;
import com.voucherx.activity.CouponActivityMapper;
import com.voucherx.activity.CouponActivityMapper.ClaimEntry;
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
    /** 从主库读取活动当前入口和 Redis 实例基线。 */
    private final CouponActivityMapper activities;
    /** 合并可信 Redis 零名额拒绝，供活动后台核查。 */
    private final ActivityEntryRecoveryJob recovery;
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
     * @param activities 主库活动入口查询
     * @param recovery 活动级恢复任务
     * @param producer 首投服务
     * @param admission 积压保护
     * @param clock 服务时钟
     * @param metrics 入口计数
     */
    DefaultClaimSubmissionService(ClaimQueryService queries, ClaimRegistrationService registration,
            RedisReservationStore reservations, CouponActivityMapper activities, ActivityEntryRecoveryJob recovery,
            CouponGrantProducer producer,
            ClaimRateControlJob admission, Clock clock, ClaimPipelineMetrics metrics) {
        this.queries = queries;
        this.registration = registration;
        this.reservations = reservations;
        this.activities = activities;
        this.recovery = recovery;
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
        return com.voucherx.common.PoolLeaseProbe.withRequest(command.requestId(), () -> submitObserved(command));
    }

    /**
     * 查回已有申请，或经 Redis 预占后登记新的受理事实。
     * @param command 本次抢券请求及其已认证的归属
     * @return 已知受理结果或下一次原号核实所需的状态
     */
    private ClaimSubmissionResult submitObserved(SubmitClaimCommand command) {
        try {
            Optional<ClaimDetails> existing = queries.findForSubmission(command.userId(), command.activityId(),
                    command.requestId());
            if (existing.isPresent()) {
                metrics.recordClaim(ClaimEvent.REPLAY);
                observeEntry(command, ClaimEvent.REPLAY.name());
                return new ClaimSubmissionResult.Recorded(existing.orElseThrow());
            }
        } catch (ClaimRequestConflictException conflict) {
            return ClaimSubmissionResult.Problem.REQUEST_CONFLICT;
        } catch (ResultUnavailableException failure) {
            return ClaimSubmissionResult.Problem.UNAVAILABLE;
        }
        ClaimEntry entry;
        try {
            entry = activities.findClaimEntry(command.activityId()).orElse(null);
        } catch (DataAccessException failure) {
            return command.verifyExistingReservation() ? ClaimSubmissionResult.Problem.OUTCOME_UNKNOWN
                    : ClaimSubmissionResult.Problem.UNAVAILABLE;
        }
        if (entry == null) {
            return command.verifyExistingReservation() ? ClaimSubmissionResult.Problem.OUTCOME_UNKNOWN
                    : ClaimSubmissionResult.Problem.ACTIVITY_NOT_FOUND;
        }

        String redisServerId = entry.redisServerId();
        if (redisServerId == null || redisServerId.isBlank()) {
            return command.verifyExistingReservation() ? ClaimSubmissionResult.Problem.OUTCOME_UNKNOWN
                    : ClaimSubmissionResult.Problem.ENTRY_NOT_READY;
        }
        var version = new ActivityVersion(command.activityId(), entry.reservationVersion());
        if (command.verifyExistingReservation() || entry.entryState() == ActivityEntryState.PAUSED_FOR_INSPECTION) {
            return verify(command, version, redisServerId);
        }
        if (entry.entryState() != ActivityEntryState.OPEN) {
            return ClaimSubmissionResult.Problem.ENTRY_NOT_READY;
        }
        boolean allowed = admission.latestSnapshot()
                .filter(snapshot -> !snapshot.paused() && clock.instant().isBefore(snapshot.validUntil())).isPresent();
        return switch (reservations.reserveOrReuse(command, version, redisServerId, allowed)) {
            case ClaimReservationResult.Held held -> {
                ClaimEvent event = held.newlyReserved() ? ClaimEvent.NEW_RESERVATION : ClaimEvent.REPLAY;
                metrics.recordClaim(event);
                observeEntry(command, event.name());
                yield register(command.atOriginalArrival(held.arrivedAt()), held.reservation(), redisServerId);
            }
            case ClaimReservationResult.OtherRequestInProgress other ->
                new ClaimSubmissionResult.OtherRequestInProgress(other.existingRequestId());
            case ClaimReservationResult.Problem problem -> reject(command, version, problem);
        };
    }

    /**
     * 凭主库基线只读核实原占用。命中后由登记事务持锁复核，查无时再次确认主库基线仍有效。
     * @param command 原号核实命令
     * @param version 主库当前活动版本
     * @param redisServerId 对应的 Redis 实例基线
     * @return 核实或受理后的答复
     */
    private ClaimSubmissionResult verify(SubmitClaimCommand command, ActivityVersion version, String redisServerId) {
        try {
            Optional<ClaimReservationResult.Held> held = reservations.findExistingReservation(version, redisServerId,
                    command.userId(), command.requestId());
            if (held.isPresent()) {
                metrics.recordClaim(ClaimEvent.REPLAY);
                observeEntry(command, ClaimEvent.REPLAY.name());
                var original = held.orElseThrow();
                return register(command.atOriginalArrival(original.arrivedAt()), original.reservation(), redisServerId);
            }
            if (!command.verifyExistingReservation()) {
                return ClaimSubmissionResult.Problem.ENTRY_NOT_READY;
            }
            return activities.findRedisServer(version).filter(redisServerId::equals).isPresent()
                    ? ClaimSubmissionResult.Problem.RESERVATION_NOT_FOUND
                    : ClaimSubmissionResult.Problem.OUTCOME_UNKNOWN;
        } catch (ClaimRequestConflictException conflict) {
            return ClaimSubmissionResult.Problem.REQUEST_CONFLICT;
        } catch (ResultUnavailableException | DataAccessException failure) {
            return ClaimSubmissionResult.Problem.OUTCOME_UNKNOWN;
        }
    }

    /**
     * 拿到可信预占才登记，且只为确认首次提交的申请安排首投。
     * @param command 归属已认证的本次提交
     * @param reservation Redis 持有的原版占用
     * @param redisServerId Lua 执行时已核实的实例基线
     * @return 主库已知的接受或拒绝原因
     */
    @Override
    public ClaimSubmissionResult register(SubmitClaimCommand command, ClaimReservation reservation,
            String redisServerId) {
        return switch (registration.accept(command, reservation, redisServerId)) {
            case ClaimRegistrationService.Registered registered -> {
                if (registered.firstAcceptance()) {
                    producer.enqueueFirst(new CouponGrantMessage(command.requestId()));
                }
                yield new ClaimSubmissionResult.Recorded(registered.claim());
            }
            case ClaimRegistrationService.Problem problem -> {
                if (problem == ClaimRegistrationService.Problem.REQUEST_CONFLICT) {
                    LOGGER.atWarn().addKeyValue("reservation", reservation).log("保留与主库归属不符的活跃预占");
                }
                yield switch (problem) {
                    case ENTRY_CHANGED -> ClaimSubmissionResult.Problem.ENTRY_NOT_READY;
                    case RESERVATION_UNVERIFIED -> ClaimSubmissionResult.Problem.OUTCOME_UNKNOWN;
                    default -> ClaimSubmissionResult.Problem.valueOf(problem.name());
                };
            }
        };
    }

    /**
     * 将 Redis 的拒绝映射为入口结果并记录本地计数。
     * @param command 用于关联评测回执的原号、归属和本次到达时刻
     * @param version 本次操作的入口版本
     * @param problem Redis 操作的结果
     * @return 面向入口的结果
     */
    private ClaimSubmissionResult.Problem reject(SubmitClaimCommand command, ActivityVersion version,
            ClaimReservationResult.Problem problem) {
        observeEntry(command, problem.name());
        return switch (problem) {
            case OVERLOADED -> {
                metrics.recordClaim(ClaimEvent.OVERLOAD_REJECTION);
                yield ClaimSubmissionResult.Problem.BUSY;
            }
            case NO_QUOTA_AVAILABLE -> {
                metrics.recordClaim(ClaimEvent.NO_QUOTA);
                recovery.observeZeroQuota(version);
                yield ClaimSubmissionResult.Problem.NO_QUOTA_AVAILABLE;
            }
            case BREAKER_OPEN -> {
                metrics.recordClaim(ClaimEvent.BREAKER_REJECTION);
                yield ClaimSubmissionResult.Problem.BUSY;
            }
            case CONNECTION_FAILED -> ClaimSubmissionResult.Problem.BUSY;
            case VERSION_NOT_READY -> ClaimSubmissionResult.Problem.ENTRY_NOT_READY;
            default -> ClaimSubmissionResult.Problem.valueOf(problem.name());
        };
    }

    /**
     * 在开启逐笔入口日志时记录本次请求的内部原因，供评测区分相同的 HTTP 忙碌答复。
     * @param command 当前请求的原号、可信归属和服务端到达时刻
     * @param outcome 预占、查回或依赖的已知内部结果
     */
    private void observeEntry(SubmitClaimCommand command, String outcome) {
        LOGGER.atDebug().addKeyValue("event", "claim_entry_outcome")
                .addKeyValue("claim_request_id", command.requestId()).addKeyValue("activity_id", command.activityId())
                .addKeyValue("user_id", command.userId()).addKeyValue("arrived_at", command.arrivedAt())
                .addKeyValue("verify_only", command.verifyExistingReservation()).addKeyValue("outcome", outcome)
                .log("抢券入口内部结果");
    }

}
