package com.voucherx.coupon.grant;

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

import com.voucherx.activity.BucketPlan;
import com.voucherx.activity.CouponActivity;
import com.voucherx.activity.CouponActivityMapper;
import com.voucherx.activity.StockBucketMapper;
import com.voucherx.claim.ClaimProcessingProperties;
import com.voucherx.claim.ClaimRequest;
import com.voucherx.claim.ClaimRequestMapper;
import com.voucherx.coupon.grant.CouponGrantResult.Retry;
import com.voucherx.coupon.grant.CouponGrantResult.Terminal;
import com.voucherx.observation.ClaimProcessingMetrics;
import com.voucherx.observation.ClaimPipelineMetrics;
import com.voucherx.observation.ClaimPipelineMetrics.OperationalEvent;
import com.voucherx.reservation.ClaimReservation;

/**
 * 按原申请号驱动一次发券。每次尝试在独立事务扣一个桶，整场售罄依据主库的新读快照。
 */
@Service
final class MySqlCouponGrantService implements CouponGrantService {

    /** 在读取主库未得到可信事实时关联原号诊断。 */
    private static final Logger LOGGER = LoggerFactory.getLogger(MySqlCouponGrantService.class);

    /** 点查申请的已提交状态。 */
    private final ClaimRequestMapper requests;

    /** 取得活动固定的分桶数。 */
    private final CouponActivityMapper activities;

    /** 读取同一主库快照的余额候选。 */
    private final StockBucketMapper buckets;

    /** 复用按用户 ID 的稳定选桶规则。 */
    private final BucketPlan bucketPlan;

    /** 验证查询取得的原终态。 */
    private final CouponGrantRecords records;

    /** 执行单桶尝试及活动级售罄后的终态裁决。 */
    private final CouponGrantTransaction transactions;

    /** 限制一次调用内发起的单桶事务数。 */
    private final ClaimProcessingProperties properties;

    /** 在发券结果确认后记录本进程的业务计数。 */
    private final ClaimProcessingMetrics metrics;

    /** 发券重试与提交确认异常计数。 */
    private final ClaimPipelineMetrics operations;

    /** 每次候选查询重新建立独立只读事务和新的主库视图。 */
    private final TransactionTemplate reads;

    /**
     * 装配独立的选桶、主库快照与发券事务。
     *
     * @param requests 申请 Mapper
     * @param activities 活动 Mapper
     * @param buckets 库存桶 Mapper
     * @param bucketPlan 既有分桶规则
     * @param records 核实已有发券结果的组件
     * @param transactions 短事务发券入口
     * @param properties 确定一次调用尝试上限的配置
     * @param metrics 首次完成和发券重放的计数
     * @param operations 发券故障计数
     * @param manager 管理普通池的事务管理器
     */
    MySqlCouponGrantService(ClaimRequestMapper requests, CouponActivityMapper activities, StockBucketMapper buckets,
            BucketPlan bucketPlan, CouponGrantRecords records, CouponGrantTransaction transactions,
            ClaimProcessingProperties properties, ClaimProcessingMetrics metrics, ClaimPipelineMetrics operations,
            PlatformTransactionManager manager) {
        this.requests = requests;
        this.activities = activities;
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
     * 先读取原号状态。待处理时按预算尝试库存桶，已有终态则查回原券或原失败原因。
     *
     * @param claimRequestId 已受理申请的全局号
     * @return 可确认的发券终态或需交给后续重试的原因
     */
    @Override
    public CouponGrantResult grantCoupon(UUID claimRequestId) {
        return com.voucherx.common.PoolLeaseProbe.withRequest(claimRequestId, () -> grantObserved(claimRequestId));
    }

    /**
     * 用普通池完成发券准备和写券，并记录最终业务结果。
     * @param claimRequestId 当前消息的原申请号
     * @return 已确认终态或后续重试原因
     */
    private CouponGrantResult grantObserved(UUID claimRequestId) {
        CouponGrantResult result;
        try {
            Preparation plan = reads.execute(status -> prepare(claimRequestId));
            result = plan.known() != null ? plan.known() : grantFromStock(plan.reservation(), plan.bucketCount());
        } catch (DataAccessException | TransactionException failure) {
            LOGGER.atWarn().addKeyValue("claim_request_id", claimRequestId).setCause(failure)
                    .log("发券未取得可信主库视图，保留原号重试");
            return Retry.PRIMARY_UNAVAILABLE;
        }
        if (result instanceof Terminal terminal) {
            metrics.recordGrant(terminal);
        } else if (result == Retry.CONTENTION) {
            operations.recordEvent(OperationalEvent.GRANT_CONTENTION);
        } else if (result == Retry.COMMIT_UNKNOWN) {
            operations.recordEvent(OperationalEvent.GRANT_UNKNOWN);
        }
        return result;
    }

    /**
     * 在一个主库快照内读原申请、核实终态或取固定桶数。
     *
     * @param requestId 原申请号
     * @return 已知结果，或本次选桶需要的固定数据
     */
    private Preparation prepare(UUID requestId) {
        ClaimRequest claim = requests.findById(requestId).orElse(null);
        Optional<CouponGrantResult> known = records.readKnown(requestId, claim);
        if (known.isPresent()) {
            return new Preparation(null, 0, known.orElseThrow());
        }
        ClaimReservation reservation = claim.reservation();
        CouponActivity activity = activities.findById(reservation.activityId()).orElse(null);
        if (activity == null) {
            LOGGER.atError().addKeyValue("claim_request_id", requestId).log("待处理申请的活动无法核实");
            return new Preparation(null, 0, Retry.PRIMARY_UNAVAILABLE);
        }
        return new Preparation(reservation, activity.configuration().bucketCount(), null);
    }

    /**
     * 预算为一时先从主库正余额候选中选桶，有余额的首桶优先。尝试未扣到时重新读取候选，包括预算耗尽时的售罄复核。
     *
     * @param reservation 申请绑定的原用户及活动
     * @param bucketCount 该活动配置的分桶数
     * @return 发券结果、活动级失败或稍后重试的原因
     */
    private CouponGrantResult grantFromStock(ClaimReservation reservation, int bucketCount) {
        UUID requestId = reservation.requestId();
        int firstBucket = bucketPlan.firstBucket(reservation.userId(), bucketCount);
        int remainingAttempts = properties.maxBucketAttempts();
        int firstAttempt = firstBucket;
        if (remainingAttempts == 1) {
            List<Integer> candidates = readPositiveBuckets(reservation.activityId());
            if (candidates.isEmpty()) {
                return transactions.finishIfSoldOut(requestId);
            }
            if (!candidates.contains(firstBucket)) {
                firstAttempt = bucketPlan.orderCandidates(firstBucket, bucketCount, candidates).getFirst();
            }
        }

        Optional<CouponGrantResult> first = transactions.tryBucket(requestId, firstAttempt);
        if (first.isPresent()) {
            return first.orElseThrow();
        }

        remainingAttempts--;
        while (true) {
            List<Integer> candidates = readPositiveBuckets(reservation.activityId());
            if (candidates.isEmpty()) {
                return transactions.finishIfSoldOut(requestId);
            }
            if (remainingAttempts == 0) {
                return Retry.CONTENTION;
            }
            for (int bucketNo : bucketPlan.orderCandidates(firstBucket, bucketCount, candidates)) {
                if (remainingAttempts == 0) {
                    break;
                }
                remainingAttempts--;
                Optional<CouponGrantResult> attempt = transactions.tryBucket(requestId, bucketNo);
                if (attempt.isPresent()) {
                    return attempt.orElseThrow();
                }
            }
        }
    }

    /**
     * 另起只读事务，以主库最新的一致性读选桶或取得售罄依据。
     *
     * @param activityId 已受理申请所属的活动
     * @return 此次视图中全部有正余额的桶号
     */
    private List<Integer> readPositiveBuckets(long activityId) {
        return reads.execute(status -> buckets.findPositiveBuckets(activityId));
    }

    /**
     * 从主库快照取得的发券起点，已有结果可直接返回，待处理行提供固定选桶参数。
     *
     * @param reservation 待处理申请的原预占，有既定结果时为空
     * @param bucketCount 需要选桶时使用的固定桶数
     * @param known 已知结果，待处理且可选桶时为空
     */
    private record Preparation(ClaimReservation reservation, int bucketCount, CouponGrantResult known) {
    }
}
