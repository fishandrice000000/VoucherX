package com.bethere.order.lock;

import com.bethere.order.OrderPaymentWindow;
import java.math.BigDecimal;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.IntSupplier;
import com.bethere.session.BucketPlan;
import com.bethere.session.TicketSessionMapper;
import java.util.function.BiFunction;
import org.springframework.transaction.TransactionStatus;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataAccessException;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.TransactionException;
import org.springframework.transaction.UnexpectedRollbackException;
import org.springframework.transaction.support.TransactionTemplate;

import com.baomidou.mybatisplus.core.incrementer.DefaultIdentifierGenerator;
import com.bethere.session.StockBucketMapper;
import com.bethere.purchase.PurchaseFailureReason;
import com.bethere.purchase.PurchaseRequest;
import com.bethere.purchase.PurchaseRequestMapper;
import com.bethere.common.MySqlFailures;
import com.bethere.order.TicketOrder;
import com.bethere.order.TicketOrderMapper;
import com.bethere.order.lock.OrderLockResult.Failed;
import com.bethere.order.lock.OrderLockResult.Locked;
import com.bethere.order.lock.OrderLockResult.Retry;
import com.bethere.order.lock.OrderLockResult.Terminal;
import com.bethere.observation.PurchasePipelineMetrics;
import com.bethere.observation.PurchasePipelineMetrics.OperationalEvent;
import com.bethere.reservation.PurchaseReservation;

/**
 * 一次普通池事务只锁一笔申请、尝试扣一个桶。扣桶、建单和写成功一起提交，冲突后退出事务再复查。
 */
@Service
@EnableConfigurationProperties(OrderPaymentWindow.class)
final class MySqlOrderLockTransaction implements OrderLockTransaction {
    /** 仅对登记原号协调真实事务的隔离夹具。 */
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private com.bethere.eval.IdentityFixture identityFixture;

    /** 本场显式开启才注入的隔离实验探针。 */
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private com.bethere.eval.ExperimentProbe experiment;

    /** 按申请号记录实际尝试和异常阶段。 */
    private static final Logger LOGGER = LoggerFactory.getLogger(MySqlOrderLockTransaction.class);

    /** 同一来源申请最多有一笔有效订单的 MySQL 索引名。 */
    private static final String SOURCE_KEY = "uk_ticket_order_purchase_request";

    /** 同一用户每场最多一笔有效订单的 MySQL 索引名。 */
    private static final String LIMIT_KEY = "uk_ticket_order_session_user";

    /** 负责申请行锁与待处理到终态的修改。 */
    private final PurchaseRequestMapper requests;

    /** 从主库读取场次发布时固定的桶数。 */
    private final TicketSessionMapper sessions;

    /** 按账号与场次桶数选择首桶。 */
    private final BucketPlan bucketPlan;

    /** 执行目标桶的正余额条件扣减。 */
    private final StockBucketMapper buckets;

    /** 查该用户持有订单事实并创建新订单。 */
    private final TicketOrderMapper tickets;

    /** 核对当前事务已读取到的原锁票结果。 */
    private final OrderLockRecords records;

    /** 锁票使用的完整付款时长，按秒精确表示纳秒小数。 */
    private final BigDecimal paymentWindow;

    /** 生成本进程的新订单编号。 */
    private final DefaultIdentifierGenerator identifiers = DefaultIdentifierGenerator.getInstance();

    /** 为每次尝试与回滚后复查开启独立普通池事务。 */
    private final TransactionTemplate writes;

    /** 已明确识别的 MySQL 锁故障计数。 */
    private final PurchasePipelineMetrics metrics;

    /**
     * 装配一次锁票尝试共享的主库事务及 SQL 操作。
     *
     * @param requests 申请 Mapper
     * @param buckets 库存桶 Mapper
     * @param sessions 场次配置 Mapper
     * @param bucketPlan 稳定选桶规则
     * @param tickets 购票订单 Mapper
     * @param records 已有锁票结果核实组件
     * @param manager 管理普通池的事务管理器
     * @param metrics 锁故障计量入口
     * @param window 新订单的完整付款窗口
     */
    MySqlOrderLockTransaction(PurchaseRequestMapper requests, StockBucketMapper buckets,
            TicketSessionMapper sessions, BucketPlan bucketPlan, TicketOrderMapper tickets, OrderLockRecords records,
            PlatformTransactionManager manager,
            PurchasePipelineMetrics metrics, OrderPaymentWindow window) {
        this.paymentWindow = window.seconds();
        this.requests = requests;
        this.buckets = buckets;
        this.sessions = sessions;
        this.bucketPlan = bucketPlan;
        this.tickets = tickets;
        this.records = records;
        this.metrics = metrics;
        this.writes = new TransactionTemplate(manager);
        this.writes.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
        this.writes.setIsolationLevel(TransactionDefinition.ISOLATION_READ_COMMITTED);
    }

    /**
     * 使用已锁申请选首桶，首桶未扣到或须先选候选时把路由带出已结束的事务。
     * @param requestId 原申请号
     * @param selectCandidateFirst 是否仅准备路由，供一次尝试预算使用
     * @return 原号结果或候选查询需要的场次及桶号
     */
    @Override
    public FirstAttempt tryFirstBucket(UUID requestId, boolean selectCandidateFirst) {
        var route = new AtomicReference<BucketRoute>();
        var result = execute(requestId, (reservation, tx) -> {
            var session = sessions.findById(reservation.sessionId()).orElse(null);
            if (session == null) {
                LOGGER.atError().addKeyValue("purchase_request_id", requestId).log("待处理申请的场次无法核实");
                return Optional.of(Retry.PRIMARY_UNAVAILABLE);
            }
            int count = session.configuration().bucketCount();
            int first = bucketPlan.firstBucket(reservation.userId(), count);
            if (identityFixture != null) {
                first = identityFixture.firstBucket(requestId, first);
            }
            route.set(new BucketRoute(reservation.sessionId(), count, first));
            if (selectCandidateFirst) {
                return Optional.empty();
            }
            return tryDebit(reservation, first, tx);
        }, true, () -> route.get().firstBucket());
        return new FirstAttempt(result, route.get());
    }

    /**
     * 在申请锁下验证资格并尝试目标桶，成功时一起提交扣桶、建单与终态。
     *
     * @param purchaseRequestId 消费者持有的原申请号
     * @param bucketNo 调用方选择的目标桶号
     * @return 已知终态或重试结果，合法扣减未命中时为空
     */
    @Override
    public Optional<OrderLockResult> tryBucket(UUID purchaseRequestId, int bucketNo) {
        return execute(purchaseRequestId, (reservation, tx) -> tryDebit(reservation, bucketNo, tx), true,
                () -> bucketNo);
    }

    /**
     * 在调用方核实整场场次无库存后，锁申请重新走终态、时间和账号购票资格判定。
     *
     * @param purchaseRequestId 与场次级售罄证据对应的原申请号
     * @return 已确认终态或需要重试的原因
     */
    @Override
    public OrderLockResult finishIfSoldOut(UUID purchaseRequestId) {
        return execute(purchaseRequestId,
                (reservation, tx) -> Optional.of(fail(reservation, PurchaseFailureReason.SOLD_OUT, null)),
                true, () -> -1).orElseThrow();
    }

    /**
     * 运行一次短事务。唯一键或状态竞争已回滚时重新锁申请，获取可以确认的业务结论。
     *
     * @param requestId 当前锁票申请号
     * @param onEligible 申请仍待处理且通过资格判断时执行的操作
     * @param bucketNo 首次建单已提交时读取实际扣减的桶号，供实验回执使用
     * @param allowRecheck 本次发生状态或唯一键竞争时是否还可在新事务复查一次
     * @return 提交后才能返回的尝试结果
     */
    private Optional<OrderLockResult> execute(UUID requestId,
            BiFunction<PurchaseReservation, TransactionStatus, Optional<OrderLockResult>> onEligible,
            boolean allowRecheck, IntSupplier bucketNo) {
        AtomicBoolean readyToCommit = new AtomicBoolean();
        var begin = experiment == null ? null : new long[1];
        try {
            var committed = writes.execute(status -> {
                if (begin != null) {
                    begin[0] = System.nanoTime();
                    experiment.event("lock_tx_start", "requestId", requestId, "txn", begin[0]);
                }
                Optional<OrderLockResult> result = decide(requestId, onEligible, status);
                readyToCommit.set(result.orElse(null) instanceof Terminal terminal && terminal.firstCompletion());
                return result;
            });
            if (begin != null && readyToCommit.get()) {
                if (committed.orElseThrow() instanceof Locked locked) {
                    if (identityFixture != null) {
                        identityFixture.committed(requestId);
                    }
                    experiment.event("lock_committed", "requestId", requestId, "txn", begin[0], "startNs", begin[0],
                            "bucket", bucketNo.getAsInt(), "orderId", locked.orderId());
                } else {
                    experiment.event("lock_failed", "requestId", requestId, "txn", begin[0], "startNs", begin[0]);
                }
            }
            return committed;
        } catch (RuntimeException failure) {
            if (readyToCommit.get() && !(failure instanceof UnexpectedRollbackException)) {
                LOGGER.atWarn().addKeyValue("purchase_request_id", requestId).setCause(failure)
                        .log("无法确认锁票事务提交结果");
                return Optional.of(Retry.COMMIT_UNKNOWN);
            }
            boolean uniqueConflict = failure instanceof DuplicateKeyException duplicate
                    && MySqlFailures.isDuplicateKey(duplicate, SOURCE_KEY);
            if (uniqueConflict || failure instanceof StateChanged) {
                LOGGER.atDebug().addKeyValue("purchase_request_id", requestId).setCause(failure)
                        .log("锁票竞争已回滚，重新核实原号和原订单");
                if (allowRecheck) {
                    return execute(requestId, (ignored, tx) -> Optional.of(Retry.CONTENTION), false, bucketNo);
                }
                return Optional.of(Retry.CONTENTION);
            }
            if (MySqlFailures.isContention(failure)) {
                metrics.recordEvent(OperationalEvent.LOCK_LOCK_FAILURE);
            }
            if (failure instanceof UnexpectedRollbackException || MySqlFailures.isContention(failure)) {
                LOGGER.atWarn().addKeyValue("purchase_request_id", requestId).setCause(failure)
                        .log("锁票锁竞争或事务回滚，稍后重试");
                return Optional.of(Retry.CONTENTION);
            }
            if (failure instanceof DataAccessException || failure instanceof TransactionException
                    || MySqlFailures.isTemporary(failure)) {
                LOGGER.atWarn().addKeyValue("purchase_request_id", requestId).setCause(failure)
                        .log("无法完成本次主库锁票尝试");
                return Optional.of(Retry.PRIMARY_UNAVAILABLE);
            }
            throw failure;
        }
    }

    /**
     * 先锁申请、查终态，再按独立 SQL 的主库时间、账号购票资格和后续操作依次裁决。
     *
     * @param requestId 要锁住并复核的申请号
     * @param onEligible 资格有效时要执行的单桶尝试、售罄或竞争复查
     * @param tx 持有当前申请行锁的事务
     * @return 可确认结果或继续选桶所需的空结果
     */
    private Optional<OrderLockResult> decide(UUID requestId,
            BiFunction<PurchaseReservation, TransactionStatus, Optional<OrderLockResult>> onEligible,
            TransactionStatus tx) {
        PurchaseRequest purchase = requests.lockById(requestId).orElse(null);
        Optional<OrderLockResult> known = records.readKnown(requestId, purchase);
        if (known.isPresent()) {
            return known;
        }
        PurchaseReservation reservation = purchase.reservation();
        // 申请锁可能等到入场截止后。拿到锁后另起一条 SQL 取时，本次扣桶资格以这次复核为准。
        Optional<TicketOrder> owned = tickets.findForUser(reservation.sessionId(), reservation.userId());
        if (owned.isPresent()) {
            if (owned.orElseThrow().purchaseRequestId().equals(requestId)) {
                LOGGER.atError().addKeyValue("purchase_request_id", requestId)
                        .log("待处理申请已关联同号来源订单，主库事实需要核实");
                return Optional.of(Retry.PRIMARY_UNAVAILABLE);
            }
            return Optional.of(
                    fail(reservation, PurchaseFailureReason.ALREADY_ORDERED, owned.orElseThrow().purchaseRequestId()));
        }
        if (!tickets.hasPaymentWindow(reservation.sessionId(), paymentWindow)) {
            return Optional.of(fail(reservation, PurchaseFailureReason.PAYMENT_WINDOW_TOO_SHORT, null));
        }
        return onEligible.apply(reservation, tx);
    }

    /**
     * 条件更新一个桶，扣到库存后创建购票订单并写申请成功。任何写入异常交给事务执行器回滚。
     *
     * @param reservation 持有申请锁且已通过资格检查的原预占
     * @param bucketNo 当前尝试的目标桶号
     * @param tx 已取得申请行锁的事务
     * @return 本次成功候选，或目标桶余额不足时为空
     */
    private Optional<OrderLockResult> tryDebit(PurchaseReservation reservation, int bucketNo, TransactionStatus tx) {
        // 申请锁在保存点之前取得。败方撤销本次扣桶与建单后，仍独占原申请直至裁决提交。
        Object beforeDebit = tx.createSavepoint();
        long start = experiment == null ? 0 : System.nanoTime();
        int changed = buckets.decrementIfAvailable(reservation.sessionId(), bucketNo);
        if (experiment != null) {
            experiment.event("bucket_update", "requestId", reservation.requestId(), "bucket", bucketNo,
                    "sessionId", reservation.sessionId(), "affected", changed, "elapsedNs", System.nanoTime() - start);
        }
        if (changed == 0) {
            return Optional.empty();
        }
        if (identityFixture != null) {
            identityFixture.debited(reservation.requestId(), bucketNo);
        }
        long orderId = identifiers.nextId(reservation);
        // 条件扣桶可能等到付款临界线之后。用新的主库语句裁决，未建单时回滚本次扣桶。
        try {
            if (tickets.insertIfPayable(orderId, reservation, bucketNo, paymentWindow) != 1) {
                tx.rollbackToSavepoint(beforeDebit);
                return Optional.of(fail(reservation, PurchaseFailureReason.PAYMENT_WINDOW_TOO_SHORT, null));
            }
        } catch (DuplicateKeyException duplicate) {
            if (!MySqlFailures.isDuplicateKey(duplicate, LIMIT_KEY)) {
                throw duplicate;
            }
            // INSERT 在冲突的唯一键上持有共享锁。READ COMMITTED 的新读视图在回滚前读取刚提交的胜方。
            // 只读不可变的建单原号，避免与同时关闭该订单的事务争抢订单主键锁。
            UUID winner = tickets.winnerAtConflict(reservation.sessionId(), reservation.userId()).orElseThrow(
                    () -> new IllegalStateException("限购键冲突后无法确认胜方订单", duplicate));
            tx.rollbackToSavepoint(beforeDebit);
            return Optional.of(fail(reservation, PurchaseFailureReason.ALREADY_ORDERED, winner));
        }
        if (requests.markSucceeded(reservation.requestId()) != 1) {
            throw new StateChanged();
        }
        return Optional.of(new Locked(reservation, orderId, true));
    }

    /**
     * 在持申请锁的事务内把待处理行转为已确认的业务失败候选。
     *
     * @param reservation 本次锁票的原预占
     * @param reason 主库按优先级复核得到的终结原因
     * @param winner 已占同场资格的胜方原号，仅已购失败时填写
     * @return 事务提交后可作为终态的记录
     */
    private Failed fail(PurchaseReservation reservation, PurchaseFailureReason reason, UUID winner) {
        if (requests.markFailed(reservation.requestId(), reason, winner) != 1) {
            throw new StateChanged();
        }
        return new Failed(reservation, reason, true);
    }

    /**
     * 锁票终态的条件更新未命中。异常沿事务回调边界传播，确保本次写入全部回滚。
     */
    @SuppressWarnings("serial")
    private static final class StateChanged extends RuntimeException {

        /**
         * 标记本次锁票终态未能从待处理状态转换。
         */
        private StateChanged() {
        }
    }
}
