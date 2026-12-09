package com.bethere.order.lock;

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
import com.bethere.session.StockBucketMapper;
import com.bethere.purchase.PurchaseProcessingProperties;
import com.bethere.order.lock.OrderLockResult.Retry;
import com.bethere.order.lock.OrderLockResult.Terminal;
import com.bethere.observation.PurchaseProcessingMetrics;
import com.bethere.observation.PurchasePipelineMetrics;
import com.bethere.observation.PurchasePipelineMetrics.OperationalEvent;

/**
 * 按原申请号驱动一次锁票。每次尝试在独立事务扣一个桶，整场售罄依据主库的新读快照。
 */
@Service
final class MySqlOrderLockService implements OrderLockService {
    /** 本场显式开启才注入的隔离实验探针。 */
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private com.bethere.eval.ExperimentProbe experiment;

    /** 在读取主库未得到可信事实时关联原号诊断。 */
    private static final Logger LOGGER = LoggerFactory.getLogger(MySqlOrderLockService.class);

    /** 读取同一主库快照的余额候选。 */
    private final StockBucketMapper buckets;

    /** 复用按用户 ID 的稳定选桶规则。 */
    private final BucketPlan bucketPlan;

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
     * @param buckets 库存桶 Mapper
     * @param bucketPlan 既有分桶规则
     * @param transactions 短事务锁票入口
     * @param properties 确定一次调用尝试上限的配置
     * @param metrics 首次完成和锁票重放的计数
     * @param operations 锁票故障计数
     * @param manager 管理普通池的事务管理器
     */
    MySqlOrderLockService(StockBucketMapper buckets,
            BucketPlan bucketPlan, OrderLockTransaction transactions,
            PurchaseProcessingProperties properties, PurchaseProcessingMetrics metrics,
            PurchasePipelineMetrics operations,
            PlatformTransactionManager manager) {
        this.buckets = buckets;
        this.bucketPlan = bucketPlan;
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
     * @param purchaseRequestId 已受理申请的全局号
     * @return 可确认的锁票终态或需交给后续重试的原因
     */
    @Override
    public OrderLockResult lockTicket(UUID purchaseRequestId) {
        if (experiment != null) {
            experiment.waitLock(purchaseRequestId);
        }
        return com.bethere.common.PoolLeaseProbe.withRequest(purchaseRequestId, () -> lockObserved(purchaseRequestId));
    }

    /**
     * 用普通池完成锁票准备和建单，并记录最终业务结果。
     * @param purchaseRequestId 当前消息的原申请号
     * @return 已确认终态或后续重试原因
     */
    private OrderLockResult lockObserved(UUID purchaseRequestId) {
        OrderLockResult result;
        try {
            result = lockFromStock(purchaseRequestId);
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
     * 先在短事务内尝试首桶。返回路由时以新快照查询候选；一次预算优先选仍有余额的首桶。
     * @param requestId 已受理的原申请号
     * @return 已确认的原单或失败原因，或等待下次投递的重试结果
     */
    private OrderLockResult lockFromStock(UUID requestId) {
        int remainingAttempts = properties.maxBucketAttempts();
        boolean selectCandidateFirst = remainingAttempts == 1;
        var first = transactions.tryFirstBucket(requestId, selectCandidateFirst);
        if (first.result().isPresent()) {
            return first.result().orElseThrow();
        }
        var route = first.route();
        if (!selectCandidateFirst) {
            remainingAttempts--;
        }
        while (true) {
            List<Integer> candidates = readPositiveBuckets(route.sessionId());
            if (candidates.isEmpty()) {
                return transactions.finishIfSoldOut(requestId);
            }
            if (remainingAttempts == 0) {
                return Retry.CONTENTION;
            }
            List<Integer> ordered = selectCandidateFirst && candidates.contains(route.firstBucket())
                    ? List.of(route.firstBucket())
                    : bucketPlan.orderCandidates(route.firstBucket(), route.bucketCount(), candidates);
            for (int bucketNo : ordered) {
                if (remainingAttempts == 0) {
                    break;
                }
                remainingAttempts--;
                Optional<OrderLockResult> attempt = transactions.tryBucket(requestId, bucketNo);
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

}
