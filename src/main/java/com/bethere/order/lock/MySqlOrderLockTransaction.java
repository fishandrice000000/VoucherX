package com.bethere.order.lock;

import com.bethere.purchase.PurchaseHandoff.Application;

import com.bethere.order.OrderPaymentWindow;
import java.math.BigDecimal;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import com.bethere.session.TicketSessionMapper;
import com.bethere.session.SessionEntryState;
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
 * 每次在场次共享锁下尝试一个桶。扣桶与唯一原号订单一起提交，冲突后退出事务再复查。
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

    /** 共享锁使换版等待本次裁决提交或回滚。 */
    private final TicketSessionMapper sessions;
    /** 按原号查回已提交的业务结果。 */
    private final PurchaseRequestMapper requests;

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

    /** 为每次尝试与回滚后复查开启独立锁票路由事务。 */
    private final TransactionTemplate writes;

    /** 已明确识别的 MySQL 锁故障计数。 */
    private final PurchasePipelineMetrics metrics;

    /**
     * 装配一次锁票尝试共享的主库事务及 SQL 操作。
     *
     * @param sessions 场次版本及售票窗口
     * @param requests 申请 Mapper
     * @param buckets 库存桶 Mapper
     * @param tickets 购票订单 Mapper
     * @param records 已有锁票结果核实组件
     * @param manager 管理当前锁票数据源的事务管理器
     * @param metrics 锁故障计量入口
     * @param window 新订单的完整付款窗口
     */
    MySqlOrderLockTransaction(TicketSessionMapper sessions, PurchaseRequestMapper requests, StockBucketMapper buckets,
            TicketOrderMapper tickets, OrderLockRecords records, PlatformTransactionManager manager,
            PurchasePipelineMetrics metrics, OrderPaymentWindow window) {
        this.paymentWindow = window.seconds();
        this.requests = requests;
        this.sessions = sessions;
        this.buckets = buckets;
        this.tickets = tickets;
        this.records = records;
        this.metrics = metrics;
        this.writes = new TransactionTemplate(manager);
        this.writes.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
        this.writes.setIsolationLevel(TransactionDefinition.ISOLATION_READ_COMMITTED);
    }

    /**
     * 在场次共享锁下验证资格并尝试目标桶，成功时一起提交扣桶、建单与终态。
     *
     * @param application 消费者持有的原申请号
     * @param bucketNo 调用方选择的目标桶号
     * @return 已知终态或重试结果，合法扣减未命中时为空
     */
    @Override
    public Optional<OrderLockResult> tryBucket(Application application, int bucketNo) {
        return execute(application, bucketNo);
    }

    /**
     * 在调用方核实整场场次无库存后，复核原消息后重新走终态、时间和账号购票资格判定。
     *
     * @param application 与场次级售罄证据对应的原申请号
     * @return 已确认终态或需要重试的原因
     */
    @Override
    public OrderLockResult finishIfSoldOut(Application application) {
        return execute(application, -1).orElseThrow();
    }

    /**
     * 执行一次单桶扣减或售罄裁决。同一原号唯一键冲突后必须结束败方事务，再查已提交结果。
     * @param application 已验签的完整申请
     * @param bucketNo 候选桶号，负一表示已经复核全场无票
     * @return 已有结果、新裁决、重试或本桶未命中
     */
    private Optional<OrderLockResult> execute(Application application, int bucketNo) {
        UUID requestId = application.hold().requestId();
        AtomicBoolean readyToCommit = new AtomicBoolean();
        var begin = experiment == null ? null : new long[1];
        try {
            var committed = writes.execute(status -> {
                if (begin != null) {
                    begin[0] = System.nanoTime();
                    experiment.event("lock_tx_start", "requestId", requestId, "txn", begin[0]);
                }
                Optional<OrderLockResult> result = decide(application, bucketNo, status);
                readyToCommit.set(result.orElse(null) instanceof Terminal terminal && terminal.firstCompletion());
                return result;
            });
            if (begin != null && readyToCommit.get()) {
                if (committed.orElseThrow() instanceof Locked locked) {
                    if (identityFixture != null) {
                        identityFixture.committed(requestId);
                    }
                    experiment.event("lock_committed", "requestId", requestId, "txn", begin[0], "startNs", begin[0],
                            "bucket", bucketNo, "orderId", locked.orderId());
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
            if (uniqueConflict) {
                return writes.execute(status -> Optional.of(records.readKnown(application,
                        requests.findById(requestId).orElse(null)).orElse(Retry.CONTENTION)));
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
     * 共享锁下核对版本和原售票时刻。已撤销基线的暂停场次允许同版签名申请继续履约。
     * @param application 已验签的原申请
     * @param bucketNo 本次候选桶，售罄复核时为负数
     * @param tx 本次业务写事务
     * @return 已确认结果、重试原因或尚需换桶
     */
    private Optional<OrderLockResult> decide(Application application, int bucketNo, TransactionStatus tx) {
        PurchaseReservation reservation = application.hold();
        UUID requestId = reservation.requestId();
        var entry = sessions.findForShare(reservation.sessionId()).orElse(null);
        if (entry == null || entry.reservationVersion() != reservation.reservationVersion()
                || entry.entryState() == SessionEntryState.REBUILDING
                || !(application.server().equals(entry.redisServerId())
                        || entry.redisServerId() == null
                                && entry.entryState() == SessionEntryState.PAUSED_FOR_INSPECTION)
                || application.arrived().isBefore(entry.saleWindow().start())
                || !application.arrived().isBefore(entry.saleWindow().end())) {
            // 换版与本次试扣交错时，旧原号只可查回，不得跨版本首次扣减。
            return Optional.of(records.readKnown(application, requests.findById(requestId).orElse(null))
                    .orElse(Retry.INVALID_REQUEST));
        }
        Optional<TicketOrder> owned = tickets.findForUser(reservation.sessionId(), reservation.userId());
        if (owned.isPresent()) {
            if (owned.orElseThrow().purchaseRequestId().equals(requestId)) {
                return Optional.of(records.readKnown(application, requests.findById(requestId).orElse(null))
                        .orElse(Retry.CONTENTION));
            }
            return Optional.of(
                    fail(application, PurchaseFailureReason.ALREADY_ORDERED, owned.orElseThrow().purchaseRequestId()));
        }
        if (!tickets.hasPaymentWindow(reservation.sessionId(), paymentWindow)) {
            return Optional.of(fail(application, PurchaseFailureReason.PAYMENT_WINDOW_TOO_SHORT, null));
        }
        return bucketNo < 0 ? Optional.of(fail(application, PurchaseFailureReason.SOLD_OUT, null))
                : tryDebit(application, bucketNo, tx);
    }

    /**
     * 条件更新一个桶，扣到库存后创建唯一原号订单。任何写入异常交给事务执行器回滚。
     *
     * @param application 通过资格检查的完整申请
     * @param bucketNo 当前尝试的目标桶号
     * @param tx 已取得场次共享锁的事务
     * @return 本次成功候选，或目标桶余额不足时为空
     */
    private Optional<OrderLockResult> tryDebit(Application application, int bucketNo, TransactionStatus tx) {
        var reservation = application.hold();
        // 保存点用于限购败方撤销本次扣减，同号冲突则回滚整个事务。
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
            if (tickets.insertIfPayable(orderId, reservation, application.arrived(), bucketNo, paymentWindow) != 1) {
                tx.rollbackToSavepoint(beforeDebit);
                return Optional.of(fail(application, PurchaseFailureReason.PAYMENT_WINDOW_TOO_SHORT, null));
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
            return Optional.of(fail(application, PurchaseFailureReason.ALREADY_ORDERED, winner));
        }
        return Optional.of(new Locked(reservation, orderId, true));
    }

    /**
     * 在本事务写入唯一的失败记录，不占同场购票资格且没有可返还的桶。
     * @param application 原始申请
     * @param reason 确定的业务失败原因
     * @param winner 限购冲突的胜方原号，其他情况为空
     * @return 提交确认后可返回的业务失败
     */
    private Failed fail(Application application, PurchaseFailureReason reason, UUID winner) {
        var reservation = application.hold();
        if (tickets.insertFailure(identifiers.nextId(reservation), reservation, application.arrived(), reason,
                winner) != 1) {
            throw new IllegalStateException("未写入原号失败结果");
        }
        return new Failed(reservation, reason, true);
    }
}
