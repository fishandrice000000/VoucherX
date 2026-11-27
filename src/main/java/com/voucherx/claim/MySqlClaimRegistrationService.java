package com.voucherx.claim;

import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.TransactionSystemException;
import org.springframework.transaction.UnexpectedRollbackException;
import org.springframework.transaction.support.TransactionTemplate;

import com.voucherx.activity.ActivityEntryState;
import com.voucherx.activity.CouponActivityMapper;
import com.voucherx.activity.CouponActivityMapper.ClaimEntry;
import com.voucherx.activity.TimeWindow;
import com.voucherx.common.MySqlFailures;
import com.voucherx.common.ResultUnavailableException;
import com.voucherx.observation.ClaimProcessingMetrics;
import com.voucherx.observation.ClaimPipelineMetrics;
import com.voucherx.observation.ClaimPipelineMetrics.OperationalEvent;
import com.voucherx.reservation.ClaimReservation;

/**
 * 用活动共享锁验证可信预占，将新申请登记为待处理。同号竞争结束后，通过独立查询读取主库胜者。
 */
@Service
final class MySqlClaimRegistrationService implements ClaimRegistrationService {

    /** 记录受理、提交确认及同号复查的异常。 */
    private static final Logger LOGGER = LoggerFactory.getLogger(MySqlClaimRegistrationService.class);

    /** 按活动主键加共享锁，直到申请登记结束。 */
    private final CouponActivityMapper activities;

    /** 和活动共享锁处于同一事务的申请写入。 */
    private final ClaimRequestMapper requests;

    /** 在主库的新只读事务中核对同号归属及结果。 */
    private final ClaimQueryService queries;

    /** 受理成功时用于计算首次检查时间。 */
    private final ClaimProcessingProperties properties;

    /** 记录提交已确认的受理事实与重放次数。 */
    private final ClaimProcessingMetrics metrics;
    /** 受理结果未知等运行事件。 */
    private final ClaimPipelineMetrics operations;

    /** 将资格复核及新申请写入绑定在同一普通池事务。 */
    private final TransactionTemplate writes;

    /**
     * 装配共享锁、申请插入、同号复查及事务结束后的计数。
     *
     * @param activities 活动表 Mapper
     * @param requests 申请表 Mapper
     * @param queries 原号查询服务
     * @param properties 主库受理与发券配置
     * @param operations 受理故障计数
     * @param metrics 本进程的受理计数
     * @param manager 管理普通池的事务管理器
     */
    MySqlClaimRegistrationService(CouponActivityMapper activities, ClaimRequestMapper requests,
            ClaimQueryService queries, ClaimProcessingProperties properties, ClaimProcessingMetrics metrics,
            ClaimPipelineMetrics operations,
            PlatformTransactionManager manager) {
        this.activities = activities;
        this.requests = requests;
        this.queries = queries;
        this.properties = properties;
        this.metrics = metrics;
        this.operations = operations;
        this.writes = new TransactionTemplate(manager);
        this.writes.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
    }

    /**
     * 校验调用和预占归属，再按主库状态登记或查回原号。首投依据的是已经确认的首次受理。
     *
     * @param command 当前调用的身份、活动、原号与入口到达时刻
     * @param reservation 由可信入口取得的原预占
     * @param redisServerId Lua 已核实的 Redis 实例基线
     * @return 已提交的申请事实或本次无法登记的原因
     */
    @Override
    public Acceptance accept(SubmitClaimCommand command, ClaimReservation reservation, String redisServerId) {
        if (command.activityId() != reservation.activityId() || command.userId() != reservation.userId()
                || !command.requestId().equals(reservation.requestId())) {
            return Problem.REQUEST_CONFLICT;
        }
        Acceptance accepted = register(command, reservation, redisServerId);
        if (accepted instanceof Registered confirmed) {
            metrics.recordAcceptance(confirmed, command.arrivedAt());
        }
        return accepted;
    }

    /**
     * 尝试新建申请，退出事务后才答复或复查。只有写入成功后提交确认丢失，才可能已有本次受理。
     *
     * @param command 当前调用
     * @param reservation 与调用归属一致的预占
     * @param redisServerId 预占使用的 Redis 实例基线
     * @return 本次已确认的受理结果，或可用原号核实的故障
     */
    private Acceptance register(SubmitClaimCommand command, ClaimReservation reservation, String redisServerId) {
        AtomicBoolean readyToCommit = new AtomicBoolean();
        Acceptance result;
        try {
            result = writes.execute(status -> {
                Acceptance candidate = insertIfEligible(command, reservation, redisServerId);
                readyToCommit.set(candidate instanceof Registered);
                return candidate;
            });
        } catch (RuntimeException failure) {
            if (readyToCommit.get() && !(failure instanceof UnexpectedRollbackException)) {
                LOGGER.atWarn().addKeyValue("claim_request_id", command.requestId()).setCause(failure)
                        .log("无法确认受理事务提交结果");
                operations.recordEvent(OperationalEvent.ACCEPTANCE_UNKNOWN);
                return Problem.OUTCOME_UNKNOWN;
            }
            // 申请表只有一个唯一键，重复键事务已回滚后才能查原号。
            if (failure instanceof DuplicateKeyException) {
                return replay(command, Problem.UNAVAILABLE);
            }
            if (failure instanceof UnexpectedRollbackException || MySqlFailures.isTemporary(failure)) {
                LOGGER.atWarn().addKeyValue("claim_request_id", command.requestId()).setCause(failure)
                        .log("本次受理尚未提交");
                return Problem.UNAVAILABLE;
            }
            throw failure;
        }
        if (result == Problem.ENTRY_CHANGED || result == Problem.RESERVATION_UNVERIFIED
                || result == Problem.OUTSIDE_CLAIM_WINDOW) {
            return replay(command, (Problem) result);
        }
        return result;
    }

    /**
     * 持活动共享锁复核版本、Redis 实例基线、开放状态及入口时间。成功写入的同一行保存首次受理时间和补发时间。
     *
     * @param command 当前调用
     * @param reservation 可信原预占
     * @param redisServerId 对应预占的实例基线
     * @return 待确认提交的首次受理或新登记未通过的原因
     */
    private Acceptance insertIfEligible(SubmitClaimCommand command, ClaimReservation reservation,
            String redisServerId) {
        ClaimEntry entry = activities.findForShare(reservation.activityId()).orElse(null);
        if (entry == null) {
            return Problem.ENTRY_CHANGED;
        }
        if (redisServerId == null || redisServerId.isBlank() || !redisServerId.equals(entry.redisServerId())) {
            return Problem.RESERVATION_UNVERIFIED;
        }
        if (entry.reservationVersion() != reservation.reservationVersion()
                || entry.entryState() != ActivityEntryState.OPEN) {
            return Problem.ENTRY_CHANGED;
        }
        TimeWindow window = entry.claimWindow();
        if (command.arrivedAt().isBefore(window.start()) || !command.arrivedAt().isBefore(window.end())) {
            return Problem.OUTSIDE_CLAIM_WINDOW;
        }
        requests.insertPending(reservation, command.arrivedAt(), properties.firstCheckDelay());
        return new Registered(new ClaimDetails(reservation.requestId(), reservation.activityId(), ClaimStatus.PENDING,
                null, null), true);
    }

    /**
     * 从独立快照查回胜者。无法核实则由调用方保留原号与原预占。
     *
     * @param command 提供查询原号与核对归属的调用
     * @param ifAbsent 已完成复查但暂未见本号时的结果
     * @return 匹配的原申请、归属冲突或对应的不可用及资格结果
     */
    private Acceptance replay(SubmitClaimCommand command, Problem ifAbsent) {
        try {
            return queries.findForSubmission(command.userId(), command.activityId(), command.requestId())
                    .<Acceptance>map(details -> new Registered(details, false)).orElse(ifAbsent);
        } catch (ClaimRequestConflictException failure) {
            return Problem.REQUEST_CONFLICT;
        } catch (ResultUnavailableException failure) {
            return Problem.UNAVAILABLE;
        }
    }

    /**
     * 持活动共享锁核对原版及实例基线，提交关闭后从新事务读取原号。重复键回滚后用同样的方式查询胜者。
     *
     * @param reservation 到期占用的原始归属
     * @param redisServerId 与到期条目一起核实的实例基线
     * @return 已提交原申请或关闭记录，确认查无且失去关闭资格时为空
     * @throws ResultUnavailableException 关闭或复查结果仍待确认
     */
    @Override
    public Optional<ClaimRequest> closeIfAbsent(ClaimReservation reservation, String redisServerId)
            throws ResultUnavailableException {
        try {
            writes.executeWithoutResult(status -> {
                ClaimEntry entry = activities.findForShare(reservation.activityId()).orElse(null);
                if (entry != null && entry.reservationVersion() == reservation.reservationVersion()
                        && entry.entryState() != ActivityEntryState.REBUILDING && redisServerId != null
                        && !redisServerId.isBlank()
                        && redisServerId.equals(entry.redisServerId())) {
                    requests.insertClosed(reservation);
                }
            });
        } catch (RuntimeException failure) {
            Throwable original = failure instanceof TransactionSystemException transaction
                    ? transaction.getOriginalException()
                    : failure;
            if (!(original instanceof DuplicateKeyException)) {
                throw new ResultUnavailableException(failure);
            }
            return Optional.of(readAfterClose(reservation)
                    .orElseThrow(() -> new ResultUnavailableException(new IllegalStateException("关闭争用后未读取到胜者"))));
        }
        return readAfterClose(reservation);
    }

    /**
     * 用独立事务读原号完整事实，交巡检核对四项归属。
     *
     * @param reservation 提供全局申请号的原占用
     * @return 主库已提交的原号记录，查无时为空
     * @throws ResultUnavailableException 主库读取没有得到可信结果
     */
    private Optional<ClaimRequest> readAfterClose(ClaimReservation reservation) throws ResultUnavailableException {
        try {
            return writes.execute(status -> requests.findById(reservation.requestId()));
        } catch (RuntimeException failure) {
            throw new ResultUnavailableException(failure);
        }
    }
}
