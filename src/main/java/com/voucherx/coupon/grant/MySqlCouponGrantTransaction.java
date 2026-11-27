package com.voucherx.coupon.grant;

import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;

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
import com.voucherx.activity.CouponActivityMapper;
import com.voucherx.activity.StockBucketMapper;
import com.voucherx.claim.ClaimFailureReason;
import com.voucherx.claim.ClaimRequest;
import com.voucherx.claim.ClaimRequestMapper;
import com.voucherx.common.MySqlFailures;
import com.voucherx.coupon.UserCoupon;
import com.voucherx.coupon.UserCouponMapper;
import com.voucherx.coupon.grant.CouponGrantResult.Failed;
import com.voucherx.coupon.grant.CouponGrantResult.Granted;
import com.voucherx.coupon.grant.CouponGrantResult.Retry;
import com.voucherx.coupon.grant.CouponGrantResult.Terminal;
import com.voucherx.observation.ClaimPipelineMetrics;
import com.voucherx.observation.ClaimPipelineMetrics.OperationalEvent;
import com.voucherx.reservation.ClaimReservation;

/**
 * 一次普通池事务只锁一笔申请、尝试扣一个桶。扣桶、建券和写成功一起提交，冲突后退出事务再复查。
 */
@Service
final class MySqlCouponGrantTransaction implements CouponGrantTransaction {

    /** 按申请号记录实际尝试和异常阶段。 */
    private static final Logger LOGGER = LoggerFactory.getLogger(MySqlCouponGrantTransaction.class);

    /** 同一来源申请最多有一张券的 MySQL 索引名。 */
    private static final String SOURCE_KEY = "uk_user_coupon_claim_request";

    /** 同一用户每场活动最多一张券的 MySQL 索引名。 */
    private static final String LIMIT_KEY = "uk_user_coupon_activity_user";

    /** 负责申请行锁与待处理到终态的修改。 */
    private final ClaimRequestMapper requests;

    /** 在持申请锁的事务内按 MySQL 当前时间复核使用截止。 */
    private final CouponActivityMapper activities;

    /** 执行目标桶的正余额条件扣减。 */
    private final StockBucketMapper buckets;

    /** 查该用户已领事实并创建新券。 */
    private final UserCouponMapper coupons;

    /** 核对当前事务已读取到的原发券结果。 */
    private final CouponGrantRecords records;

    /** 生成本进程的新券编号。 */
    private final DefaultIdentifierGenerator identifiers = DefaultIdentifierGenerator.getInstance();

    /** 为每次尝试与回滚后复查开启独立普通池事务。 */
    private final TransactionTemplate writes;

    /** 已明确识别的 MySQL 锁故障计数。 */
    private final ClaimPipelineMetrics metrics;

    /**
     * 装配一次发券尝试共享的主库事务及 SQL 操作。
     *
     * @param requests 申请 Mapper
     * @param activities 活动 Mapper
     * @param buckets 库存桶 Mapper
     * @param coupons 用户券 Mapper
     * @param records 已有发券结果核实组件
     * @param manager 管理普通池的事务管理器
     * @param metrics 锁故障计量入口
     */
    MySqlCouponGrantTransaction(ClaimRequestMapper requests, CouponActivityMapper activities, StockBucketMapper buckets,
            UserCouponMapper coupons, CouponGrantRecords records, PlatformTransactionManager manager,
            ClaimPipelineMetrics metrics) {
        this.requests = requests;
        this.activities = activities;
        this.buckets = buckets;
        this.coupons = coupons;
        this.records = records;
        this.metrics = metrics;
        this.writes = new TransactionTemplate(manager);
        this.writes.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
        this.writes.setIsolationLevel(TransactionDefinition.ISOLATION_READ_COMMITTED);
    }

    /**
     * 在申请锁下验证资格并尝试目标桶，成功时一起提交扣桶、建券与终态。
     *
     * @param claimRequestId 消费者持有的原申请号
     * @param bucketNo 调用方选择的目标桶号
     * @return 已知终态或重试结果，合法扣减未命中时为空
     */
    @Override
    public Optional<CouponGrantResult> tryBucket(UUID claimRequestId, int bucketNo) {
        return execute(claimRequestId, reservation -> tryDebit(reservation, bucketNo), true);
    }

    /**
     * 在调用方核实整场活动无库存后，锁申请重新走终态、时间和账号限领判定。
     *
     * @param claimRequestId 与活动级售罄证据对应的原申请号
     * @return 已确认终态或需要重试的原因
     */
    @Override
    public CouponGrantResult finishIfSoldOut(UUID claimRequestId) {
        return execute(claimRequestId, reservation -> Optional.of(fail(reservation, ClaimFailureReason.SOLD_OUT)),
                true).orElseThrow();
    }

    /**
     * 运行一次短事务。唯一键或状态竞争已回滚时重新锁申请，获取可以确认的业务结论。
     *
     * @param requestId 当前发券申请号
     * @param onEligible 申请仍待处理且通过资格判断时执行的操作
     * @param allowRecheck 本次发生状态或唯一键竞争时是否还可在新事务复查一次
     * @return 提交后才能返回的尝试结果
     */
    private Optional<CouponGrantResult> execute(UUID requestId,
            Function<ClaimReservation, Optional<CouponGrantResult>> onEligible, boolean allowRecheck) {
        AtomicBoolean readyToCommit = new AtomicBoolean();
        try {
            return writes.execute(status -> {
                Optional<CouponGrantResult> result = decide(requestId, onEligible);
                readyToCommit.set(result.orElse(null) instanceof Terminal terminal && terminal.firstCompletion());
                return result;
            });
        } catch (RuntimeException failure) {
            if (readyToCommit.get() && !(failure instanceof UnexpectedRollbackException)) {
                LOGGER.atWarn().addKeyValue("claim_request_id", requestId).setCause(failure)
                        .log("无法确认发券事务提交结果");
                return Optional.of(Retry.COMMIT_UNKNOWN);
            }
            boolean uniqueConflict = failure instanceof DuplicateKeyException duplicate
                    && (MySqlFailures.isDuplicateKey(duplicate, SOURCE_KEY)
                            || MySqlFailures.isDuplicateKey(duplicate, LIMIT_KEY));
            if (uniqueConflict || failure instanceof StateChanged) {
                LOGGER.atDebug().addKeyValue("claim_request_id", requestId).setCause(failure)
                        .log("发券竞争已回滚，重新核实原号和原券");
                if (allowRecheck) {
                    return execute(requestId, ignored -> Optional.of(Retry.CONTENTION), false);
                }
                return Optional.of(Retry.CONTENTION);
            }
            if (MySqlFailures.isContention(failure)) {
                metrics.recordEvent(OperationalEvent.GRANT_LOCK_FAILURE);
            }
            if (failure instanceof UnexpectedRollbackException || MySqlFailures.isContention(failure)) {
                LOGGER.atWarn().addKeyValue("claim_request_id", requestId).setCause(failure)
                        .log("发券锁竞争或事务回滚，稍后重试");
                return Optional.of(Retry.CONTENTION);
            }
            if (failure instanceof DataAccessException || failure instanceof TransactionException
                    || MySqlFailures.isTemporary(failure)) {
                LOGGER.atWarn().addKeyValue("claim_request_id", requestId).setCause(failure)
                        .log("无法完成本次主库发券尝试");
                return Optional.of(Retry.PRIMARY_UNAVAILABLE);
            }
            throw failure;
        }
    }

    /**
     * 先锁申请、查终态，再按独立 SQL 的主库时间、账号限领和后续操作依次裁决。
     *
     * @param requestId 要锁住并复核的申请号
     * @param onEligible 资格有效时要执行的单桶尝试、售罄或竞争复查
     * @return 可确认结果或继续选桶所需的空结果
     */
    private Optional<CouponGrantResult> decide(UUID requestId,
            Function<ClaimReservation, Optional<CouponGrantResult>> onEligible) {
        ClaimRequest claim = requests.lockById(requestId).orElse(null);
        Optional<CouponGrantResult> known = records.readKnown(requestId, claim);
        if (known.isPresent()) {
            return known;
        }
        ClaimReservation reservation = claim.reservation();
        // 申请锁可能等到用券截止后。拿到锁后另起一条 SQL 取时，本次扣桶资格以这次复核为准。
        Optional<Boolean> expired = activities.hasUseWindowEnded(reservation.activityId());
        if (expired.isEmpty()) {
            LOGGER.atError().addKeyValue("claim_request_id", requestId).log("发券申请关联的活动无法核实");
            return Optional.of(Retry.PRIMARY_UNAVAILABLE);
        }
        if (expired.orElseThrow()) {
            return Optional.of(fail(reservation, ClaimFailureReason.USE_WINDOW_ENDED));
        }
        Optional<UserCoupon> owned = coupons.findForUser(reservation.activityId(), reservation.userId());
        if (owned.isPresent()) {
            if (owned.orElseThrow().claimRequestId().equals(requestId)) {
                LOGGER.atError().addKeyValue("claim_request_id", requestId)
                        .log("待处理申请已关联同号来源券，主库事实需要核实");
                return Optional.of(Retry.PRIMARY_UNAVAILABLE);
            }
            return Optional.of(fail(reservation, ClaimFailureReason.ALREADY_CLAIMED));
        }
        return onEligible.apply(reservation);
    }

    /**
     * 条件更新一个桶，扣到库存后创建用户券并写申请成功。任何写入异常交给事务执行器回滚。
     *
     * @param reservation 持有申请锁且已通过资格检查的原预占
     * @param bucketNo 当前尝试的目标桶号
     * @return 本次成功候选，或目标桶余额不足时为空
     */
    private Optional<CouponGrantResult> tryDebit(ClaimReservation reservation, int bucketNo) {
        if (buckets.decrementIfAvailable(reservation.activityId(), bucketNo) == 0) {
            return Optional.empty();
        }
        long couponId = identifiers.nextId(reservation);
        coupons.insert(new UserCoupon(couponId, reservation.requestId(), reservation.userId(), reservation.activityId(),
                null));
        if (requests.markSucceeded(reservation.requestId()) != 1) {
            throw new StateChanged();
        }
        return Optional.of(new Granted(reservation, couponId, true));
    }

    /**
     * 在持申请锁的事务内把待处理行转为已确认的业务失败候选。
     *
     * @param reservation 本次发券的原预占
     * @param reason 主库按优先级复核得到的终结原因
     * @return 事务提交后可作为终态的记录
     */
    private Failed fail(ClaimReservation reservation, ClaimFailureReason reason) {
        if (requests.markFailed(reservation.requestId(), reason) != 1) {
            throw new StateChanged();
        }
        return new Failed(reservation, reason, true);
    }

    /**
     * 发券终态的条件更新未命中。异常沿事务回调边界传播，确保本次写入全部回滚。
     */
    @SuppressWarnings("serial")
    private static final class StateChanged extends RuntimeException {

        /**
         * 标记本次发券终态未能从待处理状态转换。
         */
        private StateChanged() {
        }
    }
}
