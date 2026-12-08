package com.bethere.checkin;

import java.time.Duration;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.UnexpectedRollbackException;
import org.springframework.transaction.support.TransactionTemplate;

import com.bethere.common.MySqlFailures;
import com.bethere.common.ResultUnavailableException;
import com.bethere.observation.PurchasePipelineMetrics;
import com.bethere.observation.PurchasePipelineMetrics.OperationalEvent;
import com.bethere.checkin.CheckInResult.Problem;
import com.bethere.checkin.CheckInResult.Succeeded;

/** 以验票专用池中的一条已提交成功记录确认入场，在原事务结束后重读并发胜者。 */
@Service
final class MySqlCheckInService implements CheckInService {
    /** 仅对登记原号协调真实事务的隔离夹具。 */
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private com.bethere.eval.IdentityFixture identityFixture;

    /** 记录验票结果、提交未知和数据库故障。 */
    private static final Logger LOGGER = LoggerFactory.getLogger(MySqlCheckInService.class);

    /** 由主办方和验票号约束一笔成功入场。 */
    private static final String REQUEST_KEY = "uk_ticket_checkin_organizer_request";

    /** 票号主键约束每张票最多产生一条成功入场。 */
    private static final String TICKET_KEY = "PRIMARY";

    /** 验票成功记录与票的使用条件均从专用会话读取。 */
    private final CheckInMapper checkIns;

    /** 尝试验票，持有写入引入的锁直到事务结束。 */
    private final TransactionTemplate writes;

    /** 按原号查询和重复键复查各使用新的专用池只读事务。 */
    private final TransactionTemplate reads;

    /** 验票首次提交、重放及故障计数。 */
    private final PurchasePipelineMetrics metrics;

    /**
     * 为验票提交和原号查询建立专用池事务。
     *
     * @param checkIns 验票专用 Mapper
     * @param metrics 验票计量入口
     * @param manager 验票专用事务管理器
     */
    MySqlCheckInService(CheckInMapper checkIns,
            @Qualifier("checkinTransactionManager") PlatformTransactionManager manager,
            PurchasePipelineMetrics metrics) {
        this.checkIns = checkIns;
        this.metrics = metrics;
        writes = new TransactionTemplate(manager);
        writes.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
        writes.setIsolationLevel(TransactionDefinition.ISOLATION_REPEATABLE_READ);
        reads = new TransactionTemplate(manager);
        reads.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
        reads.setIsolationLevel(TransactionDefinition.ISOLATION_REPEATABLE_READ);
        reads.setReadOnly(true);
    }

    /**
     * 校验原号、票归属和入场窗口，成功插入提交后返回回执。重放与首笔成功分别记录。
     *
     * @param command 已认证主办方、票、验票号及此次到达时刻
     * @return 已确认的回执或业务拒绝、暂时不可用、提交待确认
     * @throws IllegalStateException 本次未提交且发生内部错误
     */
    @Override
    public CheckInResult checkIn(CheckInCommand command) {
        if (identityFixture != null) {
            command = identityFixture.clock(command);
        }
        long started = System.nanoTime();
        CheckInResult result = attempt(command);
        if (result instanceof Succeeded success) {
            metrics.recordCheckIn(success.firstCheckIn(), Duration.ofNanos(System.nanoTime() - started));
            LOGGER.atInfo().addKeyValue("organizer_id", command.organizerId())
                    .addKeyValue("checkin_request_no", command.requestNo())
                    .addKeyValue("ticket_id", command.ticketId())
                    .addKeyValue("first_checkin", success.firstCheckIn())
                    .addKeyValue("elapsed_nanos", System.nanoTime() - started).log("已核实主办方验票结果");
        }
        return result;
    }

    /**
     * 尝试写入成功记录，保留事务回调内的首因。SQL 已写成并进入提交阶段时，优先判断提交确认是否丢失。
     *
     * @param command 主办方发起的验票请求
     * @return 本次调用能确认的验票结果
     * @throws IllegalStateException 本次未提交且发生内部错误
     */
    private CheckInResult attempt(CheckInCommand command) {
        AtomicBoolean inserted = new AtomicBoolean();
        AtomicReference<RuntimeException> callbackFailure = new AtomicReference<>();
        try {
            return writes.execute(status -> {
                try {
                    CheckInResult known = inspect(command);
                    if (known != null) {
                        return known;
                    }
                    var checkin = new TicketCheckIn(command.ticketId(), command.organizerId(), command.requestNo(),
                            command.arrivedAt());
                    var success = new Succeeded(receipt(checkin), true);
                    if (identityFixture != null) {
                        identityFixture.beforeInsert(command);
                    }
                    checkIns.insert(checkin);
                    if (checkIns.markCheckedIn(command.ticketId()) != 1) {
                        throw new IllegalStateException("电子票缺少可入场的原订单");
                    }
                    inserted.set(true);
                    return success;
                } catch (RuntimeException failure) {
                    callbackFailure.set(failure);
                    throw failure;
                }
            });
        } catch (RuntimeException failure) {
            if (inserted.get() && !(failure instanceof UnexpectedRollbackException)) {
                LOGGER.atWarn().addKeyValue("organizer_id", command.organizerId())
                        .addKeyValue("checkin_request_no", command.requestNo())
                        .setCause(failure).log("无法确认验票提交结果");
                metrics.recordEvent(OperationalEvent.CHECK_IN_UNKNOWN);
                return Problem.OUTCOME_UNKNOWN;
            }
            RuntimeException first = callbackFailure.get() == null ? failure : callbackFailure.get();
            if (first != failure) {
                LOGGER.atWarn().addKeyValue("organizer_id", command.organizerId())
                        .addKeyValue("checkin_request_no", command.requestNo())
                        .addKeyValue("callback_failure", first.toString()).setCause(failure).log("验票回滚同时发生故障");
            }
            if (first instanceof DuplicateKeyException duplicate
                    && (MySqlFailures.isDuplicateKey(duplicate, TICKET_KEY)
                            || MySqlFailures.isDuplicateKey(duplicate, REQUEST_KEY))) {
                return replay(command);
            }
            if (MySqlFailures.isContention(first)) {
                metrics.recordEvent(OperationalEvent.CHECK_IN_LOCK_FAILURE);
            }
            if (first instanceof UnexpectedRollbackException || MySqlFailures.isTemporary(first)
                    || MySqlFailures.isContention(first)) {
                LOGGER.atWarn().addKeyValue("organizer_id", command.organizerId())
                        .addKeyValue("checkin_request_no", command.requestNo())
                        .setCause(first).log("本次验票未提交");
                return Problem.UNAVAILABLE;
            }
            throw internalError(command.organizerId(), command.requestNo(), first);
        }
    }

    /**
     * 从新事务核实已提交胜者，只读答复。原号优先于同票的另一笔入场。
     *
     * @param command 发生唯一键冲突的原请求
     * @return 胜者能确认的原回执或拒绝，暂不可核实时返回不可用
     * @throws IllegalStateException 复查发生内部错误
     */
    private CheckInResult replay(CheckInCommand command) {
        try {
            CheckInResult known = reads.execute(status -> inspect(command));
            if (known != null) {
                return known;
            }
            LOGGER.atWarn().addKeyValue("organizer_id", command.organizerId())
                    .addKeyValue("checkin_request_no", command.requestNo()).log("验票冲突后暂未查到胜者");
        } catch (RuntimeException failure) {
            if (!MySqlFailures.isTemporary(failure) && !MySqlFailures.isContention(failure)) {
                throw internalError(command.organizerId(), command.requestNo(), failure);
            }
            LOGGER.atWarn().addKeyValue("organizer_id", command.organizerId())
                    .addKeyValue("checkin_request_no", command.requestNo())
                    .setCause(failure).log("无法复查验票冲突");
        }
        return Problem.UNAVAILABLE;
    }

    /**
     * 在同一专用池快照按原号、票归属、已用和到达时刻顺序检查。
     *
     * @param command 本次交易的主办方、票、原号和到达时刻
     * @return 原回执或业务拒绝，通过全部检查时为空
     */
    private CheckInResult inspect(CheckInCommand command) {
        var original = checkIns.findByRequest(command.organizerId(), command.requestNo());
        if (original.isPresent()) {
            var winner = original.orElseThrow();
            return winner.ticketId() == command.ticketId() ? new Succeeded(receipt(winner), false)
                    : Problem.REQUEST_CONFLICT;
        }
        var terms = checkIns.findTicketTerms(command.ticketId()).orElse(null);
        if (terms == null || terms.organizerId() != command.organizerId()) {
            return Problem.INVALID_TICKET;
        }
        if (checkIns.findByTicket(command.ticketId()).isPresent()) {
            return Problem.ALREADY_CHECKED_IN;
        }
        if (command.arrivedAt().isBefore(terms.admissionWindow().start())
                || command.arrivedAt().isBefore(terms.issuedAt())) {
            return Problem.NOT_YET_VALID;
        }
        if (!command.arrivedAt().isBefore(terms.admissionWindow().end())) {
            return Problem.EXPIRED;
        }
        return null;
    }

    /**
     * 按主办方与原号读取已经提交的成功记录。
     *
     * @param organizerId 认证层绑定的主办方
     * @param requestNo 该主办方保存的原验票号
     * @return 原成功回执，确认查无时为空
     * @throws ResultUnavailableException 主库暂时无法读取或专用池借连接失败
     * @throws IllegalStateException 查询发生内部错误
     */
    @Override
    public Optional<CheckInReceipt> findForOrganizer(long organizerId, String requestNo)
            throws ResultUnavailableException {
        try {
            return reads.execute(status -> checkIns.findByRequest(organizerId, requestNo).map(this::receipt));
        } catch (RuntimeException failure) {
            if (MySqlFailures.isTemporary(failure) || MySqlFailures.isContention(failure)) {
                LOGGER.atWarn().addKeyValue("organizer_id", organizerId)
                        .addKeyValue("checkin_request_no", requestNo).setCause(failure)
                        .log("暂时无法查询验票结果");
                throw new ResultUnavailableException(failure);
            }
            throw internalError(organizerId, requestNo, failure);
        }
    }

    /**
     * 将成功行转成验票终端可保存的凭据。
     *
     * @param checkin 已查询到或准备提交的成功验票行
     * @return 包含原号、票号及原到达时刻的回执
     */
    private CheckInReceipt receipt(TicketCheckIn checkin) {
        return new CheckInReceipt(checkin.requestNo(), checkin.ticketId(), checkin.checkedInAt());
    }

    /**
     * 保存数据库故障诊断并生成由验票 HTTP 层统一处理的内部异常。
     *
     * @param organizerId 该笔交易的认证主办方
     * @param requestNo 用于回查的原验票号
     * @param failure 本次验票未提交或查询失败的内部原因
     * @return 保留原始原因的异常
     */
    private IllegalStateException internalError(long organizerId, String requestNo, RuntimeException failure) {
        LOGGER.atError().addKeyValue("organizer_id", organizerId).addKeyValue("checkin_request_no", requestNo)
                .setCause(failure).log("验票访问主库发生内部错误");
        return new IllegalStateException("验票访问主库发生内部错误", failure);
    }
}
