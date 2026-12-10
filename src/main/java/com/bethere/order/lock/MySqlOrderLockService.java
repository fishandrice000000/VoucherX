package com.bethere.order.lock;

import com.bethere.purchase.PurchaseHandoff.Application;

import java.util.List;
import java.util.Optional;
import java.util.UUID;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataAccessException;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.TransactionException;
import org.springframework.transaction.support.TransactionTemplate;

import com.bethere.session.BucketPlan;
import com.bethere.session.TicketSession;
import com.bethere.session.TicketSessionMapper;
import com.bethere.session.StockBucketMapper;
import com.bethere.purchase.PurchaseProcessingProperties;
import com.bethere.purchase.PurchaseRequest;
import com.bethere.purchase.PurchaseRequestMapper;
import com.bethere.order.lock.OrderLockResult.Retry;
import com.bethere.order.lock.OrderLockResult.Terminal;
import com.bethere.observation.PurchaseProcessingMetrics;
import com.bethere.observation.PurchasePipelineMetrics;
import com.bethere.observation.PurchasePipelineMetrics.OperationalEvent;
import com.bethere.reservation.PurchaseReservation;

/**
 * 按原申请号驱动一次锁票。每次尝试在独立事务扣一个桶，整场售罄依据主库的新读快照。
 */
@Service
final class MySqlOrderLockService implements OrderLockService {
    /** 仅对登记原号协调真实事务的隔离夹具。 */
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private com.bethere.eval.IdentityFixture identityFixture;

    /** 本场显式开启才注入的隔离实验探针。 */
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private com.bethere.eval.ExperimentProbe experiment;

    /** 在读取主库未得到可信事实时关联原号诊断。 */
    private static final Logger LOGGER = LoggerFactory.getLogger(MySqlOrderLockService.class);

    /** 点查申请的已提交状态。 */
    private final PurchaseRequestMapper requests;

    /** 取得场次固定的分桶数。 */
    private final TicketSessionMapper sessions;

    /** 读取同一主库快照的余额候选。 */
    private final StockBucketMapper buckets;

    /** 复用按用户 ID 的稳定选桶规则。 */
    private final BucketPlan bucketPlan;

    /** 验证查询取得的原终态。 */
    private final OrderLockRecords records;

    /** 执行单桶尝试及场次级售罄后的终态裁决。 */
    private final OrderLockTransaction transactions;

    /** 限制一次调用内发起的单桶事务数。 */
    private final PurchaseProcessingProperties properties;

    /** 在锁票结果确认后记录本进程的业务计数。 */
    private final PurchaseProcessingMetrics metrics;

    /** 锁票重试与提交确认异常计数。 */
    private final PurchasePipelineMetrics operations;

    /** 每次候选查询重新建立独立只读事务和新的主库视图。 */
    private final TransactionTemplate reads;

    /**
     * 装配独立的选桶、主库快照与锁票事务。
     *
     * @param requests 申请 Mapper
     * @param sessions 场次 Mapper
     * @param buckets 库存桶 Mapper
     * @param bucketPlan 既有分桶规则
     * @param records 核实已有锁票结果的组件
     * @param transactions 短事务锁票入口
     * @param properties 确定一次调用尝试上限的配置
     * @param metrics 首次完成和锁票重放的计数
     * @param operations 锁票故障计数
     * @param manager 管理普通池的事务管理器
     */
    MySqlOrderLockService(PurchaseRequestMapper requests, TicketSessionMapper sessions, StockBucketMapper buckets,
            BucketPlan bucketPlan, OrderLockRecords records, OrderLockTransaction transactions,
            PurchaseProcessingProperties properties, PurchaseProcessingMetrics metrics,
            PurchasePipelineMetrics operations,
            PlatformTransactionManager manager) {
        this.requests = requests;
        this.sessions = sessions;
        this.buckets = buckets;
        this.bucketPlan = bucketPlan;
        this.records = records;
        this.transactions = transactions;
        this.properties = properties;
        this.metrics = metrics;
        this.operations = operations;
        this.reads = new TransactionTemplate(manager);
        this.reads.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
        this.reads.setIsolationLevel(TransactionDefinition.ISOLATION_REPEATABLE_READ);
        this.reads.setReadOnly(true);
    }

    /**
     * 先读取原号状态。待处理时按预算尝试库存桶，已有终态则查回原单或原失败原因。
     *
     * @param application 已受理申请的全局号
     * @return 可确认的锁票终态或需交给后续重试的原因
     */
    @Override
    public OrderLockResult lockTicket(Application application) {
        UUID purchaseRequestId = application.hold().requestId();
        if (experiment != null) {
            if (identityFixture != null) {
                identityFixture.observe(application.hold());
            }
            experiment.waitLock(purchaseRequestId);
        }
        return com.bethere.common.PoolLeaseProbe.withRequest(purchaseRequestId, () -> lockObserved(application));
    }

    /**
     * 使用锁票池分别完成准备和单桶尝试，并记录最终业务结果。
     * @param application 当前消息的原申请号
     * @return 已确认终态或后续重试原因
     */
    private OrderLockResult lockObserved(Application application) {
        UUID purchaseRequestId = application.hold().requestId();
        OrderLockResult result;
        try {
            Preparation plan = reads.execute(status -> prepare(application));
            result = plan.known() != null ? plan.known() : lockFromStock(application, plan.bucketCount());
        } catch (DataAccessException | TransactionException failure) {
            LOGGER.atWarn().addKeyValue("purchase_request_id", purchaseRequestId).setCause(failure)
                    .log("锁票未取得可信主库视图，保留原号重试");
            return Retry.PRIMARY_UNAVAILABLE;
        }
        if (result instanceof Terminal terminal) {
            metrics.recordLock(terminal);
        } else if (result == Retry.CONTENTION) {
            operations.recordEvent(OperationalEvent.LOCK_CONTENTION);
        } else if (result == Retry.COMMIT_UNKNOWN) {
            operations.recordEvent(OperationalEvent.LOCK_UNKNOWN);
        }
        return result;
    }

    /**
     * 在一个主库快照内读原申请、核实终态或取固定桶数。
     *
     * @param application 已验签的原占用及首次到达时间
     * @return 已知结果，或本次选桶需要的固定数据
     */
    private Preparation prepare(Application application) {
        UUID requestId = application.hold().requestId();
        PurchaseRequest purchase = requests.findById(application.hold().requestId()).orElse(null);
        Optional<OrderLockResult> known = records.readKnown(application, purchase);
        if (known.isPresent()) {
            return new Preparation(0, known.orElseThrow());
        }
        PurchaseReservation reservation = application.hold();
        TicketSession session = sessions.findById(reservation.sessionId()).orElse(null);
        if (session == null) {
            LOGGER.atError().addKeyValue("purchase_request_id", requestId).log("待处理申请的场次无法核实");
            return new Preparation(0, Retry.PRIMARY_UNAVAILABLE);
        }
        return new Preparation(session.configuration().bucketCount(), null);
    }

    /**
     * 预算为一时先从主库正余额候选中选桶，有余额的首桶优先。尝试未扣到时重新读取候选，包括预算耗尽时的售罄复核。
     *
     * @param application 完整申请及原始资格
     * @param bucketCount 该场次配置的分桶数
     * @return 锁票结果、场次级失败或稍后重试的原因
     */
    private OrderLockResult lockFromStock(Application application, int bucketCount) {
        PurchaseReservation reservation = application.hold();
        UUID requestId = reservation.requestId();
        int firstBucket = bucketPlan.firstBucket(reservation.userId(), bucketCount);
        if (identityFixture != null) {
            firstBucket = identityFixture.firstBucket(requestId, firstBucket);
        }
        int remainingAttempts = properties.maxBucketAttempts();
        int firstAttempt = firstBucket;
        if (remainingAttempts == 1) {
            List<Integer> candidates = readPositiveBuckets(reservation.sessionId());
            if (candidates.isEmpty()) {
                return transactions.finishIfSoldOut(application);
            }
            if (!candidates.contains(firstBucket)) {
                firstAttempt = bucketPlan.orderCandidates(firstBucket, bucketCount, candidates).getFirst();
            }
        }

        Optional<OrderLockResult> first = transactions.tryBucket(application, firstAttempt);
        if (first.isPresent()) {
            return first.orElseThrow();
        }

        remainingAttempts--;
        while (true) {
            List<Integer> candidates = readPositiveBuckets(reservation.sessionId());
            if (candidates.isEmpty()) {
                return transactions.finishIfSoldOut(application);
            }
            if (remainingAttempts == 0) {
                return Retry.CONTENTION;
            }
            for (int bucketNo : bucketPlan.orderCandidates(firstBucket, bucketCount, candidates)) {
                if (remainingAttempts == 0) {
                    break;
                }
                remainingAttempts--;
                Optional<OrderLockResult> attempt = transactions.tryBucket(application, bucketNo);
                if (attempt.isPresent()) {
                    return attempt.orElseThrow();
                }
            }
        }
    }

    /**
     * 另起只读事务，以主库最新的一致性读选桶或取得售罄依据。
     *
     * @param sessionId 已受理申请所属的场次
     * @return 此次视图中全部有正余额的桶号
     */
    private List<Integer> readPositiveBuckets(long sessionId) {
        return reads.execute(status -> buckets.findPositiveBuckets(sessionId));
    }

    /**
     * 从主库快照取得的锁票起点，已有结果可直接返回，待处理行提供固定选桶参数。
     *
     * @param reservation 待处理申请的原预占，有既定结果时为空
     * @param bucketCount 需要选桶时使用的固定桶数
     * @param known 已知结果，待处理且可选桶时为空
     */
    private record Preparation(int bucketCount, OrderLockResult known) {
    }
}
