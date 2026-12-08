package com.bethere.purchase;

import java.util.concurrent.atomic.AtomicBoolean;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.UnexpectedRollbackException;
import org.springframework.transaction.support.TransactionTemplate;

import com.bethere.session.SessionEntryState;
import com.bethere.session.TicketSessionMapper;
import com.bethere.session.TicketSessionMapper.PurchaseEntry;
import com.bethere.session.TimeWindow;
import com.bethere.common.MySqlFailures;
import com.bethere.common.ResultUnavailableException;
import com.bethere.observation.PurchaseProcessingMetrics;
import com.bethere.observation.PurchasePipelineMetrics;
import com.bethere.observation.PurchasePipelineMetrics.OperationalEvent;
import com.bethere.reservation.PurchaseReservation;

/**
 * 用场次共享锁验证可信预占，将新申请登记为待处理。同号竞争结束后，通过独立查询读取主库胜者。
 */
@Service
final class MySqlPurchaseRegistrationService implements PurchaseRegistrationService {

    /** 记录受理、提交确认及同号复查的异常。 */
    private static final Logger LOGGER = LoggerFactory.getLogger(MySqlPurchaseRegistrationService.class);

    /** 按场次主键加共享锁，直到申请登记结束。 */
    private final TicketSessionMapper sessions;

    /** 和场次共享锁处于同一事务的申请写入。 */
    private final PurchaseRequestMapper requests;

    /** 在主库的新只读事务中核对同号归属及结果。 */
    private final PurchaseQueryService queries;

    /** 受理成功时用于计算首次检查时间。 */
    private final PurchaseProcessingProperties properties;

    /** 记录提交已确认的受理事实与重放次数。 */
    private final PurchaseProcessingMetrics metrics;
    /** 受理结果未知等运行事件。 */
    private final PurchasePipelineMetrics operations;

    /** 将资格复核及新申请写入绑定在同一普通池事务。 */
    private final TransactionTemplate writes;

    /**
     * 装配共享锁、申请插入、同号复查及事务结束后的计数。
     *
     * @param sessions 场次表 Mapper
     * @param requests 申请表 Mapper
     * @param queries 原号查询服务
     * @param properties 主库受理与锁票配置
     * @param operations 受理故障计数
     * @param metrics 本进程的受理计数
     * @param manager 管理普通池的事务管理器
     */
    MySqlPurchaseRegistrationService(TicketSessionMapper sessions, PurchaseRequestMapper requests,
            PurchaseQueryService queries, PurchaseProcessingProperties properties, PurchaseProcessingMetrics metrics,
            PurchasePipelineMetrics operations,
            PlatformTransactionManager manager) {
        this.sessions = sessions;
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
     * @param command 当前调用的身份、场次、原号与入口到达时刻
     * @param reservation 由可信入口取得的原预占
     * @param redisServerId Lua 已核实的 Redis 实例基线
     * @return 已提交的申请事实或本次无法登记的原因
     */
    @Override
    public Acceptance accept(SubmitPurchaseCommand command, PurchaseReservation reservation, String redisServerId) {
        if (command.sessionId() != reservation.sessionId() || command.userId() != reservation.userId()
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
    private Acceptance register(SubmitPurchaseCommand command, PurchaseReservation reservation, String redisServerId) {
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
                LOGGER.atWarn().addKeyValue("purchase_request_id", command.requestId()).setCause(failure)
                        .log("无法确认受理事务提交结果");
                operations.recordEvent(OperationalEvent.ACCEPTANCE_UNKNOWN);
                return Problem.OUTCOME_UNKNOWN;
            }
            // 申请表只有一个唯一键，重复键事务已回滚后才能查原号。
            if (failure instanceof DuplicateKeyException) {
                return replay(command, Problem.UNAVAILABLE);
            }
            if (failure instanceof UnexpectedRollbackException || MySqlFailures.isTemporary(failure)) {
                LOGGER.atWarn().addKeyValue("purchase_request_id", command.requestId()).setCause(failure)
                        .log("本次受理尚未提交");
                return Problem.UNAVAILABLE;
            }
            throw failure;
        }
        if (result == Problem.ENTRY_CHANGED || result == Problem.RESERVATION_UNVERIFIED
                || result == Problem.OUTSIDE_PURCHASE_WINDOW) {
            return replay(command, (Problem) result);
        }
        return result;
    }

    /**
     * 持场次共享锁复核版本、Redis 实例基线、开放状态及入口时间。成功写入的同一行保存首次受理时间和补发时间。
     *
     * @param command 当前调用
     * @param reservation 可信原预占
     * @param redisServerId 对应预占的实例基线
     * @return 待确认提交的首次受理或新登记未通过的原因
     */
    private Acceptance insertIfEligible(SubmitPurchaseCommand command, PurchaseReservation reservation,
            String redisServerId) {
        PurchaseEntry entry = sessions.findForShare(reservation.sessionId()).orElse(null);
        if (entry == null) {
            return Problem.ENTRY_CHANGED;
        }
        if (redisServerId == null || redisServerId.isBlank() || !redisServerId.equals(entry.redisServerId())) {
            return Problem.RESERVATION_UNVERIFIED;
        }
        if (entry.reservationVersion() != reservation.reservationVersion()
                || entry.entryState() == SessionEntryState.REBUILDING) {
            return Problem.ENTRY_CHANGED;
        }
        TimeWindow window = entry.saleWindow();
        if (command.arrivedAt().isBefore(window.start()) || !command.arrivedAt().isBefore(window.end())) {
            return Problem.OUTSIDE_PURCHASE_WINDOW;
        }
        requests.insertPending(reservation, command.arrivedAt(), properties.firstCheckDelay());
        return new Registered(
                new PurchaseDetails(reservation.requestId(), reservation.sessionId(), PurchaseStatus.PENDING,
                        null, null, null),
                true);
    }

    /**
     * 从独立快照查回胜者。无法核实则由调用方保留原号与原预占。
     *
     * @param command 提供查询原号与核对归属的调用
     * @param ifAbsent 已完成复查但暂未见本号时的结果
     * @return 匹配的原申请、归属冲突或对应的不可用及资格结果
     */
    private Acceptance replay(SubmitPurchaseCommand command, Problem ifAbsent) {
        try {
            return queries.findForSubmission(command.userId(), command.sessionId(), command.requestId())
                    .<Acceptance>map(details -> new Registered(details, false)).orElse(ifAbsent);
        } catch (PurchaseRequestConflictException failure) {
            return Problem.REQUEST_CONFLICT;
        } catch (ResultUnavailableException failure) {
            return Problem.UNAVAILABLE;
        }
    }
}
