package com.bethere.purchase;

import java.time.Clock;
import java.util.Optional;
import java.util.concurrent.TimeoutException;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataAccessException;
import org.springframework.stereotype.Service;

import com.bethere.session.SessionEntryRecoveryJob;
import com.bethere.session.SessionEntryState;
import com.bethere.session.SessionVersion;
import com.bethere.session.TicketSessionMapper.PurchaseEntry;
import com.bethere.admission.PurchaseRateControlJob;
import com.bethere.common.ResultUnavailableException;
import com.bethere.order.lock.OrderLockMessage;
import com.bethere.order.lock.OrderLockProducer;
import com.bethere.observation.PurchasePipelineMetrics;
import com.bethere.observation.TicketMetrics.PurchaseEvent;
import com.bethere.reservation.PurchaseEntryIndex;
import com.bethere.reservation.PurchaseEntryIndex.Route;
import com.bethere.reservation.PurchaseReservation;
import com.bethere.reservation.PurchaseReservationResult;
import com.bethere.reservation.RedisReservationStore;

/** 依次编排主库查回、原号预占或核实，再按承诺点选择持久化路径。 */
@Service
final class DefaultPurchaseSubmissionService implements PurchaseSubmissionService {
    /** 本场显式开启才注入的隔离实验探针。 */
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private com.bethere.eval.ExperimentProbe experiment;

    /** 记录请求提交过程中的名额和归属差异。 */
    private static final Logger LOGGER = LoggerFactory.getLogger(DefaultPurchaseSubmissionService.class);
    /** 读取已提交的同号申请。 */
    private final PurchaseQueryService queries;
    /** 按版本和可信预占登记。 */
    private final PurchaseRegistrationService registration;
    /** 单节点的预占和核实入口。 */
    private final RedisReservationStore reservations;
    /** 读取完整的全局原号过滤器与场次路由。 */
    private final PurchaseEntryIndex index;
    /** 冷场次、可信查无和故障查回的主库预算。 */
    private final PurchaseEntryReads reads;
    /** 合并可信 Redis 零名额拒绝，供场次后台核查。 */
    private final SessionEntryRecoveryJob recovery;
    /** 根据试验配置选择主库提交或同步刷盘作为首次承诺点。 */
    private final PurchaseHandoff handoff;
    /** 完整申请或已登记原号的投递入口。 */
    private final OrderLockProducer producer;
    /** 积压保护的最新样本。 */
    private final PurchaseRateControlJob admission;
    /** 判断样本有效性的时钟。 */
    private final Clock clock;
    /** 入口事件计数。 */
    private final PurchasePipelineMetrics metrics;

    /**
     * 装配购票各阶段。
     * @param queries 主库申请查回服务
     * @param registration 主库受理服务
     * @param reservations Redis 操作
     * @param index 原号过滤器和 Redis 场次路由
     * @param reads 主库查回与场次基线复核
     * @param recovery 场次级恢复任务
     * @param handoff 受理承诺及凭证配置
     * @param producer 首投服务
     * @param admission 积压保护
     * @param clock 服务时钟
     * @param metrics 入口计数
     */
    DefaultPurchaseSubmissionService(PurchaseQueryService queries, PurchaseRegistrationService registration,
            RedisReservationStore reservations, PurchaseEntryIndex index, PurchaseEntryReads reads,
            SessionEntryRecoveryJob recovery,
            OrderLockProducer producer, PurchaseHandoff handoff,
            PurchaseRateControlJob admission, Clock clock, PurchasePipelineMetrics metrics) {
        this.queries = queries;
        this.registration = registration;
        this.reservations = reservations;
        this.index = index;
        this.reads = reads;
        this.recovery = recovery;
        this.producer = producer;
        this.handoff = handoff;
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
    public PurchaseSubmissionResult submit(SubmitPurchaseCommand command) {
        if (experiment != null) {
            return experiment.submission(command.requestId(), () -> com.bethere.common.PoolLeaseProbe.withRequest(
                    command.requestId(), () -> submitObserved(command, true)));
        }
        return com.bethere.common.PoolLeaseProbe.withRequest(command.requestId(), () -> submitObserved(command, true));
    }

    /**
     * 查回已有申请，或经 Redis 预占后登记新的受理事实。
     * @param command 本次购票请求及其已认证的归属
     * @param retry 是否还有一次重查并发同号的机会
     * @return 已知受理结果或下一次原号核实所需的状态
     */
    private PurchaseSubmissionResult submitObserved(SubmitPurchaseCommand command, boolean retry) {
        if (experiment != null && experiment.frontReads) {
            var existing = recorded(command);
            if (existing != null) {
                return existing;
            }
            try {
                var entry = experiment.read(command.requestId(), "session",
                        () -> reads.point(command.sessionId())).orElse(null);
                if (entry == null) {
                    return command.verifyExistingReservation() ? PurchaseSubmissionResult.Problem.OUTCOME_UNKNOWN
                            : PurchaseSubmissionResult.Problem.SESSION_NOT_FOUND;
                }
                return submitRouted(command,
                        new Route(entry.reservationVersion(), entry.redisServerId(), entry.entryState()), retry);
            } catch (DataAccessException failure) {
                return PurchaseSubmissionResult.Problem.UNAVAILABLE;
            }
        }
        PurchaseEntryIndex.Probe probe;
        try {
            probe = index.lookup(command.sessionId(), command.requestId());
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            return PurchaseSubmissionResult.Problem.UNAVAILABLE;
        } catch (TimeoutException rebuilding) {
            return PurchaseSubmissionResult.Problem.UNAVAILABLE;
        } catch (ResultUnavailableException failure) {
            return fallback(command);
        }
        if (experiment != null) {
            experiment.event("entry_index", "requestId", command.requestId(), "maybe", probe.maybe(), "hot",
                    probe.route() != null);
        }
        if (probe.maybe()) {
            PurchaseSubmissionResult existing = recorded(command);
            if (existing != null) {
                return existing;
            }
        }
        Route route = probe.route();
        if (route == null) {
            try {
                PurchaseEntry entry = (experiment == null ? reads.cold(command.sessionId())
                        : experiment.read(command.requestId(), "session", () -> reads.cold(command.sessionId())))
                        .orElse(null);
                if (entry == null) {
                    return command.verifyExistingReservation() ? PurchaseSubmissionResult.Problem.OUTCOME_UNKNOWN
                            : PurchaseSubmissionResult.Problem.SESSION_NOT_FOUND;
                }
                index.cacheRoute(command.sessionId(), entry);
                route = new Route(entry.reservationVersion(), entry.redisServerId(), entry.entryState());
            } catch (DataAccessException | ResultUnavailableException failure) {
                return command.verifyExistingReservation() ? PurchaseSubmissionResult.Problem.OUTCOME_UNKNOWN
                        : PurchaseSubmissionResult.Problem.UNAVAILABLE;
            }
        }
        return submitRouted(command.withNegativeLookup(!probe.maybe()), route, retry);
    }

    /**
     * Redis 通信故障时仅在有限预算内查回主库原号；查空继续保留不确定语义。
     * @param command 用户提交
     * @return 原有详情、冲突或可重试故障
     */
    private PurchaseSubmissionResult fallback(SubmitPurchaseCommand command) {
        try (var permit = reads.acquire(false, command.requestId())) {
            if (permit == null) {
                return PurchaseSubmissionResult.Problem.UNAVAILABLE;
            }
            PurchaseSubmissionResult known = recorded(command);
            if (known != null) {
                return known;
            }
            return command.verifyExistingReservation() ? PurchaseSubmissionResult.Problem.OUTCOME_UNKNOWN
                    : PurchaseSubmissionResult.Problem.BUSY;
        }
    }

    /**
     * 从权威主库读取同号详情，检查用户与场次。
     * @param command 已认证的用户提交
     * @return 已有答复或故障，可信查无时为空
     */
    private PurchaseSubmissionResult recorded(SubmitPurchaseCommand command) {
        return experiment == null ? recordedResult(command)
                : experiment.read(command.requestId(), "request", () -> recordedResult(command));
    }

    /**
     * 执行主库查回并核实原号归属。
     * @param command 提交时的账号、场次与待查原号
     * @return 已记录的原申请、冲突或查无时的空值
     */
    private PurchaseSubmissionResult recordedResult(SubmitPurchaseCommand command) {
        try {
            Optional<PurchaseDetails> existing = queries.findForSubmission(command.userId(), command.sessionId(),
                    command.requestId());
            if (existing.isEmpty()) {
                return null;
            }
            metrics.recordPurchase(PurchaseEvent.REPLAY);
            observeEntry(command, PurchaseEvent.REPLAY.name());
            return new PurchaseSubmissionResult.Recorded(existing.orElseThrow());
        } catch (PurchaseRequestConflictException conflict) {
            return PurchaseSubmissionResult.Problem.REQUEST_CONFLICT;
        } catch (ResultUnavailableException failure) {
            return PurchaseSubmissionResult.Problem.UNAVAILABLE;
        }
    }

    /**
     * 使用 Redis 实例与版本绑定执行一次核实或预占。只有首次阴性竞争才需重新查主库。
     * @param command 当前请求与阴性检查结果
     * @param route 目标场次的入口信息
     * @param retry 是否可再探测一次并发变化
     * @return 已知受理或业务拒绝
     */
    private PurchaseSubmissionResult submitRouted(SubmitPurchaseCommand command, Route route, boolean retry) {
        String redisServerId = route.server();
        if (redisServerId == null || redisServerId.isBlank()) {
            return command.verifyExistingReservation() ? PurchaseSubmissionResult.Problem.OUTCOME_UNKNOWN
                    : PurchaseSubmissionResult.Problem.ENTRY_NOT_READY;
        }
        var version = new SessionVersion(command.sessionId(), route.version());
        if (command.verifyExistingReservation() || route.state() == SessionEntryState.PAUSED_FOR_INSPECTION) {
            return verify(command, version, redisServerId);
        }
        if (route.state() != SessionEntryState.OPEN) {
            return PurchaseSubmissionResult.Problem.ENTRY_NOT_READY;
        }
        var snapshot = admission.latestSnapshot();
        boolean allowed = snapshot.filter(value -> !value.paused() && clock.instant().isBefore(value.validUntil()))
                .isPresent();
        if (experiment != null && !allowed) {
            experiment.event("admission_paused", "requestId", command.requestId(), "reason",
                    snapshot.filter(value -> clock.instant().isBefore(value.validUntil())).isEmpty() ? "stale"
                            : "backlog");
        }
        return switch (reservations.reserveOrReuse(command, version, redisServerId, allowed)) {
            case PurchaseReservationResult.Held held -> {
                PurchaseEvent event = held.newlyReserved() ? PurchaseEvent.NEW_RESERVATION : PurchaseEvent.REPLAY;
                metrics.recordPurchase(event);
                observeEntry(command, event.name());
                if (handoff.broker() && held.newlyReserved()) {
                    yield send(command.atOriginalArrival(held.arrivedAt()), held.reservation(), redisServerId);
                }
                yield register(command.atOriginalArrival(held.arrivedAt()), held.reservation(), redisServerId);
            }
            case PurchaseReservationResult.ExistingOrder order -> knownOwner(command, order.requestId(), true);
            case PurchaseReservationResult.OtherRequestInProgress other ->
                knownOwner(command, other.existingRequestId(), false);
            case PurchaseReservationResult.Problem.RECHECK -> retry
                    ? submitObserved(command, false)
                    : PurchaseSubmissionResult.Problem.OUTCOME_UNKNOWN;
            case PurchaseReservationResult.Problem problem -> reject(command, version, problem);
        };
    }

    /**
     * 同场本人改用新号时，按 Redis 保存的原号复核主库。若锁票已经提交，即使其 Redis 结清尚未到达也能读出原单。
     * @param command 新号提交的认证账号和场次
     * @param original 该账号原先占用取得的申请号
     * @param locked Redis 是否已经结清为订单标记
     * @return 已建订单的原号进度、仍在途的原号提示，或依赖故障
     */
    private PurchaseSubmissionResult knownOwner(SubmitPurchaseCommand command, java.util.UUID original,
            boolean locked) {
        var owner = new SubmitPurchaseCommand(command.userId(), command.sessionId(), original, command.arrivedAt(),
                false);
        PurchaseSubmissionResult known = experiment == null ? recordedResult(owner)
                : experiment.read(command.requestId(), "account", () -> recordedResult(owner));
        if (known instanceof PurchaseSubmissionResult.Recorded record && record.purchase().order() != null) {
            return known;
        }
        if (known instanceof PurchaseSubmissionResult.Problem problem) {
            return problem;
        }
        return locked ? PurchaseSubmissionResult.Problem.OUTCOME_UNKNOWN
                : new PurchaseSubmissionResult.OtherRequestInProgress(original);
    }

    /**
     * 凭主库基线只读核实原占用。命中后由登记事务持锁复核，查无时再次确认主库基线仍有效。
     * @param command 原号核实命令
     * @param version 主库当前场次版本
     * @param redisServerId 对应的 Redis 实例基线
     * @return 核实或受理后的答复
     */
    private PurchaseSubmissionResult verify(SubmitPurchaseCommand command, SessionVersion version,
            String redisServerId) {
        try {
            Optional<PurchaseReservationResult.Held> held = reservations.findExistingReservation(version, redisServerId,
                    command.userId(), command.requestId());
            if (held.isPresent()) {
                metrics.recordPurchase(PurchaseEvent.REPLAY);
                observeEntry(command, PurchaseEvent.REPLAY.name());
                var original = held.orElseThrow();
                return register(command.atOriginalArrival(original.arrivedAt()), original.reservation(), redisServerId);
            }
            if (!command.verifyExistingReservation()) {
                return PurchaseSubmissionResult.Problem.ENTRY_NOT_READY;
            }
            if (command.membership() != SubmitPurchaseCommand.Membership.ABSENT
                    || index.lookup(command.sessionId(), command.requestId()).maybe()) {
                PurchaseSubmissionResult settled = recorded(command);
                if (settled != null) {
                    return settled;
                }
            }
            return reads.confirms(version, redisServerId)
                    ? PurchaseSubmissionResult.Problem.RESERVATION_NOT_FOUND
                    : PurchaseSubmissionResult.Problem.OUTCOME_UNKNOWN;
        } catch (PurchaseRequestConflictException conflict) {
            return PurchaseSubmissionResult.Problem.REQUEST_CONFLICT;
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            return PurchaseSubmissionResult.Problem.OUTCOME_UNKNOWN;
        } catch (ResultUnavailableException | DataAccessException | TimeoutException failure) {
            return PurchaseSubmissionResult.Problem.OUTCOME_UNKNOWN;
        }
    }

    /**
     * 原号重提及到期巡检先复用已确认的承诺，主库档只为首建申请安排首投。
     * @param command 归属已认证的本次提交
     * @param reservation Redis 持有的原版占用
     * @param redisServerId Lua 执行时已核实的实例基线
     * @return 主库已知的接受或拒绝原因
     */
    @Override
    public PurchaseSubmissionResult register(SubmitPurchaseCommand command, PurchaseReservation reservation,
            String redisServerId) {
        if (handoff.broker()) {
            try {
                if (index.brokerConfirmed(reservation, redisServerId)) {
                    return pending(reservation);
                }
            } catch (ResultUnavailableException unavailable) {
                return PurchaseSubmissionResult.Problem.OUTCOME_UNKNOWN;
            }
            return send(command, reservation, redisServerId);
        }
        return switch (registration.accept(command, reservation, redisServerId)) {
            case PurchaseRegistrationService.Registered registered -> {
                if (registered.firstAcceptance()) {
                    if (experiment != null) {
                        experiment.event("accepted", "requestId", command.requestId());
                    }
                    producer.enqueueFirst(new OrderLockMessage(command.requestId()));
                }
                yield new PurchaseSubmissionResult.Recorded(registered.purchase());
            }
            case PurchaseRegistrationService.Problem problem -> {
                if (problem == PurchaseRegistrationService.Problem.REQUEST_CONFLICT) {
                    LOGGER.atWarn().addKeyValue("reservation", reservation).log("保留与主库归属不符的活跃预占");
                }
                yield switch (problem) {
                    case ENTRY_CHANGED -> PurchaseSubmissionResult.Problem.ENTRY_NOT_READY;
                    case RESERVATION_UNVERIFIED -> PurchaseSubmissionResult.Problem.OUTCOME_UNKNOWN;
                    default -> PurchaseSubmissionResult.Problem.valueOf(problem.name());
                };
            }
        };
    }

    /**
     * 同步投递签名申请。回执未确认只查同一 Redis 占用，持久化成功后写缓存失败仍须兑现承诺。
     * @param command 包含原始到达时间的请求
     * @param reservation 原占用
     * @param server 预占时的 Redis 进程
     * @return 可查回的受理结果或原号待核实
     */
    private PurchaseSubmissionResult send(SubmitPurchaseCommand command, PurchaseReservation reservation,
            String server) {
        var id = reservation.requestId();
        String application = handoff.encode(reservation, command.arrivedAt(), server);
        long started = System.nanoTime();
        var result = producer.sendApplication(new OrderLockMessage(id), application);
        if (experiment != null) {
            experiment.event("mq_acceptance", "requestId", id, "result", result.name(),
                    "sendNs", System.nanoTime() - started);
        }
        if (result == OrderLockProducer.SendResult.CONFIRMED) {
            if (experiment != null) {
                experiment.event("accepted", "requestId", id);
            }
            try {
                index.confirmBroker(reservation, server);
            } catch (ResultUnavailableException failure) {
                LOGGER.atWarn().addKeyValue("purchase_request_id", id).setCause(failure)
                        .log("受理已持久化，Redis 标记未确认");
            }
            return pending(reservation);
        }
        try {
            if (index.brokerConfirmed(reservation, server)) {
                return pending(reservation);
            }
        } catch (ResultUnavailableException failure) {
            LOGGER.atWarn().addKeyValue("purchase_request_id", id).setCause(failure).log("MQ 发送后无法核实原占用");
        }
        return PurchaseSubmissionResult.Problem.OUTCOME_UNKNOWN;
    }

    /**
     * 使用已确认的原号和场次生成查询回执，不推断订单是否已锁票。
     * @param reservation 已确认受理的原占用
     * @return 待查询锁票结果的申请
     */
    private static PurchaseSubmissionResult.Recorded pending(PurchaseReservation reservation) {
        return new PurchaseSubmissionResult.Recorded(new PurchaseDetails(reservation.requestId(),
                reservation.sessionId(), PurchaseStatus.PENDING, null, null, null));
    }

    /**
     * 将 Redis 的拒绝映射为入口结果并记录本地计数。
     * @param command 用于关联评测回执的原号、归属和本次到达时刻
     * @param version 本次操作的入口版本
     * @param problem Redis 操作的结果
     * @return 面向入口的结果
     */
    private PurchaseSubmissionResult.Problem reject(SubmitPurchaseCommand command, SessionVersion version,
            PurchaseReservationResult.Problem problem) {
        observeEntry(command, problem.name());
        return switch (problem) {
            case OVERLOADED -> {
                metrics.recordPurchase(PurchaseEvent.OVERLOAD_REJECTION);
                yield PurchaseSubmissionResult.Problem.BUSY;
            }
            case NO_QUOTA_AVAILABLE -> {
                metrics.recordPurchase(PurchaseEvent.NO_QUOTA);
                recovery.observeZeroQuota(version);
                yield PurchaseSubmissionResult.Problem.NO_QUOTA_AVAILABLE;
            }
            case BREAKER_OPEN -> {
                metrics.recordPurchase(PurchaseEvent.BREAKER_REJECTION);
                yield PurchaseSubmissionResult.Problem.BUSY;
            }
            case CONNECTION_FAILED -> PurchaseSubmissionResult.Problem.BUSY;
            case VERSION_NOT_READY -> PurchaseSubmissionResult.Problem.ENTRY_NOT_READY;
            default -> PurchaseSubmissionResult.Problem.valueOf(problem.name());
        };
    }

    /**
     * 在开启逐笔入口日志时记录本次请求的内部原因，供评测区分相同的 HTTP 忙碌答复。
     * @param command 当前请求的原号、可信归属和服务端到达时刻
     * @param outcome 预占、查回或依赖的已知内部结果
     */
    private void observeEntry(SubmitPurchaseCommand command, String outcome) {
        LOGGER.atDebug().addKeyValue("event", "purchase_entry_outcome")
                .addKeyValue("purchase_request_id", command.requestId()).addKeyValue("session_id", command.sessionId())
                .addKeyValue("account_id", command.userId()).addKeyValue("arrived_at", command.arrivedAt())
                .addKeyValue("verify_only", command.verifyExistingReservation()).addKeyValue("outcome", outcome)
                .log("购票入口内部结果");
    }

}
