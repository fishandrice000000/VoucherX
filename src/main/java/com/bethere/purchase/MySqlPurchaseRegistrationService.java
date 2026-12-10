package com.bethere.purchase;

import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;
import jakarta.annotation.PreDestroy;

import com.bethere.eval.ExperimentProbe;
import com.bethere.purchase.RegistrationQueue.Item;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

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

    /** Broker 档仅接收已经由消费端验签的完整申请。 */
    private final boolean broker;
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

    /** 仅在合批档创建，单笔档仍由原调用线程直接执行。 */
    private final RegistrationQueue batches;

    /** 仅专项评测开启，按整批记录申请号、等候和事务耗时。 */
    private final Optional<ExperimentProbe> experiment;

    /**
     * 装配共享锁、申请插入、同号复查及事务结束后的计数。
     *
     * @param sessions 场次表 Mapper
     * @param requests 申请表 Mapper
     * @param queries 原号查询服务
     * @param properties 主库受理与锁票配置
     * @param operations 受理故障计数
     * @param metrics 本进程的受理计数
     * @param manager 管理购票池的事务管理器
     * @param settings 受理写入策略与并行预算
     * @param handoff 首次承诺策略
     * @param experiment 仅实验环境安装的事件探针
     */
    MySqlPurchaseRegistrationService(TicketSessionMapper sessions, PurchaseRequestMapper requests,
            PurchaseQueryService queries, PurchaseProcessingProperties properties, PurchaseProcessingMetrics metrics,
            PurchasePipelineMetrics operations,
            PlatformTransactionManager manager, RegistrationSettings settings, Optional<ExperimentProbe> experiment,
            PurchaseHandoff handoff) {
        this.broker = handoff.broker();
        this.sessions = sessions;
        this.requests = requests;
        this.queries = queries;
        this.properties = properties;
        this.metrics = metrics;
        this.operations = operations;
        this.writes = new TransactionTemplate(manager);
        this.writes.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
        this.experiment = experiment;
        this.batches = settings.mode() == RegistrationSettings.Mode.ADAPTIVE
                ? new RegistrationQueue(settings, this::registerBatch)
                : null;
    }

    /** 停止收取新登记，等候已入队事务完成后再由容器释放数据源。 */
    @PreDestroy
    void close() {
        if (batches != null) {
            batches.close();
        }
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
        Acceptance accepted = batches == null ? register(command, reservation, redisServerId)
                : batches.submit(new Item(command, reservation, redisServerId, System.nanoTime())).join();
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
        Problem problem = ineligible(command, reservation, redisServerId, entry);
        if (problem != null) {
            return problem;
        }
        requests.insertPending(reservation, command.arrivedAt(), properties.firstCheckDelay());
        return firstAcceptance(reservation);
    }

    /**
     * 调用方持有场次共享锁时，按原始到达时刻和预占基线逐条复核。
     * @param command 携带原始到达时间的命令
     * @param reservation 待登记的可信预占
     * @param redisServerId 预占时核实的实例基线
     * @param entry 已取得共享锁的场次，缺失时为空
     * @return 不允许登记的原因，允许时为空
     */
    private Problem ineligible(SubmitPurchaseCommand command, PurchaseReservation reservation, String redisServerId,
            PurchaseEntry entry) {
        if (entry == null) {
            return Problem.ENTRY_CHANGED;
        }
        // 实例重启会撤销 Redis 绑定。同版暂停期间只允许从已验签的原消息接续，仍按原时刻验窗。
        boolean recovering = broker && entry.entryState() == SessionEntryState.PAUSED_FOR_INSPECTION
                && entry.redisServerId() == null;
        if (redisServerId == null || redisServerId.isBlank()
                || (!recovering && !redisServerId.equals(entry.redisServerId()))) {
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
        return null;
    }

    /**
     * 构造本次新写入的待处理行对应的回执，提交前不对调用方可见。
     * @param reservation 该行保存的原始预占
     * @return 首次受理结果
     */
    private Registered firstAcceptance(PurchaseReservation reservation) {
        return new Registered(
                new PurchaseDetails(reservation.requestId(), reservation.sessionId(), PurchaseStatus.PENDING,
                        null, null, null),
                true);
    }

    /**
     * 写线程每批执行一个独立事务。仅在明确未写入或重复键回滚后，逐号隔离重放与资格问题。
     * @param items 调用入口已经核对归属的非空申请列表
     * @return 与入队顺序一致的各号结果，提交未知时整批等待原号核实
     */
    List<Acceptance> registerBatch(List<Item> items) {
        BatchTiming timing = new BatchTiming();
        boolean inserted;
        try {
            inserted = writes.execute(status -> {
                timing.entered = System.nanoTime();
                // 全部场次先按相同顺序取共享锁，逐条核验后才允许写入。
                var entries = new HashMap<Long, PurchaseEntry>();
                items.stream().map(item -> item.reservation().sessionId()).distinct().sorted()
                        .forEach(id -> entries.put(id, sessions.findForShare(id).orElse(null)));
                for (Item item : items) {
                    if (ineligible(item.command(), item.reservation(), item.redisServerId(),
                            entries.get(item.reservation().sessionId())) != null) {
                        status.setRollbackOnly();
                        return false;
                    }
                }
                requests.insertPendingBatch(items, properties.firstCheckDelay());
                TransactionSynchronizationManager.registerSynchronization(timing);
                return true;
            });
        } catch (RuntimeException failure) {
            if (timing.committing != 0 && !(failure instanceof UnexpectedRollbackException)) {
                LOGGER.warn("无法确认整批受理事务提交结果，涉及 {} 次申请", items.size(), failure);
                items.forEach(item -> operations.recordEvent(OperationalEvent.ACCEPTANCE_UNKNOWN));
                return Collections.nCopies(items.size(), Problem.OUTCOME_UNKNOWN);
            }
            if (failure instanceof DuplicateKeyException) {
                if (items.size() == 1) {
                    return List.of(replay(items.getFirst().command(), Problem.UNAVAILABLE));
                }
                return registerSeparately(items);
            }
            if (failure instanceof UnexpectedRollbackException || MySqlFailures.isTemporary(failure)) {
                LOGGER.warn("本批 {} 次受理未提交", items.size(), failure);
                return Collections.nCopies(items.size(), Problem.UNAVAILABLE);
            }
            throw failure;
        }
        if (!inserted) {
            return registerSeparately(items);
        }
        long finished = System.nanoTime();
        experiment.ifPresent(probe -> probe.event("acceptance_batch",
                "requestIds", items.stream().map(item -> item.command().requestId()).toList(),
                "queueNs", items.stream().map(item -> timing.started - item.queuedNs()).toList(),
                "transactionNs", finished - timing.started, "commitNs", timing.committed - timing.committing,
                "connectionNs", finished - timing.entered));
        return items.stream().<Acceptance>map(item -> firstAcceptance(item.reservation())).toList();
    }

    /**
     * 在失败批次释放全部锁后重用单笔逻辑，各自持有新事务，不再次进入队列。
     * @param items 已复核归属但需独立裁决的原批次
     * @return 逐号受理、重放、冲突或不可用结果
     */
    private List<Acceptance> registerSeparately(List<Item> items) {
        return items.stream().map(item -> register(item.command(), item.reservation(), item.redisServerId())).toList();
    }

    /** 每批独享的单调计时。提交阶段由 Spring 事务同步回调夹取，含少量框架开销。 */
    private static final class BatchTiming implements TransactionSynchronization {
        /** 准备开启新事务，尚未借连接。 */
        private final long started = System.nanoTime();
        /** 事务回调开始，连接已借到。 */
        private long entered;
        /** 执行实际提交前的同步点。 */
        private long committing;
        /** 主库确认提交后的同步点。 */
        private long committed;

        /** 从此处起连接故障可能意味着提交确认丢失。 */
        @Override
        public void beforeCompletion() {
            committing = System.nanoTime();
        }

        /** 记录成功提交时刻，不在事务回调中唤醒入口或安排首投。 */
        @Override
        public void afterCommit() {
            committed = System.nanoTime();
        }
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
