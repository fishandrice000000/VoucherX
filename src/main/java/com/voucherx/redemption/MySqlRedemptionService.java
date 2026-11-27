package com.voucherx.redemption;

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

import com.voucherx.common.MySqlFailures;
import com.voucherx.common.ResultUnavailableException;
import com.voucherx.observation.ClaimPipelineMetrics;
import com.voucherx.observation.ClaimPipelineMetrics.OperationalEvent;
import com.voucherx.redemption.RedemptionResult.Problem;
import com.voucherx.redemption.RedemptionResult.Succeeded;

/** 以核销专用池中的一条已提交成功记录确认抵扣，在原事务结束后重读并发胜者。 */
@Service
final class MySqlRedemptionService implements RedemptionService {

    /** 记录核销结果、提交未知和数据库故障。 */
    private static final Logger LOGGER = LoggerFactory.getLogger(MySqlRedemptionService.class);

    /** 由商家和核销号约束一笔成功抵扣。 */
    private static final String REQUEST_KEY = "uk_coupon_redemption_merchant_request";

    /** 券号主键约束每张券最多产生一条成功抵扣。 */
    private static final String COUPON_KEY = "PRIMARY";

    /** 核销成功记录与券的使用条件均从专用会话读取。 */
    private final RedemptionMapper redemptions;

    /** 尝试核销，持有写入引入的锁直到事务结束。 */
    private final TransactionTemplate writes;

    /** 按原号查询和重复键复查各使用新的专用池只读事务。 */
    private final TransactionTemplate reads;

    /** 核销首次提交、重放及故障计数。 */
    private final ClaimPipelineMetrics metrics;

    /**
     * 为核销提交和原号查询建立专用池事务。
     *
     * @param redemptions 核销专用 Mapper
     * @param metrics 核销计量入口
     * @param manager 核销专用事务管理器
     */
    MySqlRedemptionService(RedemptionMapper redemptions,
            @Qualifier("redemptionTransactionManager") PlatformTransactionManager manager,
            ClaimPipelineMetrics metrics) {
        this.redemptions = redemptions;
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
     * 校验原号、券归属和使用窗口，成功插入提交后返回回执。重放与首笔成功分别记录。
     *
     * @param command 已认证商家、券、核销号及此次到达时刻
     * @return 已确认的回执或业务拒绝、暂时不可用、提交待确认
     * @throws IllegalStateException 本次未提交且发生内部错误
     */
    @Override
    public RedemptionResult redeem(RedeemCouponCommand command) {
        long started = System.nanoTime();
        RedemptionResult result = attempt(command);
        if (result instanceof Succeeded success) {
            metrics.recordRedemption(success.firstRedemption(), Duration.ofNanos(System.nanoTime() - started));
            LOGGER.atInfo().addKeyValue("merchant_id", command.merchantId())
                    .addKeyValue("redemption_request_no", command.requestNo())
                    .addKeyValue("coupon_id", command.couponId())
                    .addKeyValue("first_redemption", success.firstRedemption())
                    .addKeyValue("elapsed_nanos", System.nanoTime() - started).log("已核实商家核销结果");
        }
        return result;
    }

    /**
     * 尝试写入成功记录，保留事务回调内的首因。SQL 已写成并进入提交阶段时，优先判断提交确认是否丢失。
     *
     * @param command 商家发起的核销请求
     * @return 本次调用能确认的核销结果
     * @throws IllegalStateException 本次未提交且发生内部错误
     */
    private RedemptionResult attempt(RedeemCouponCommand command) {
        AtomicBoolean inserted = new AtomicBoolean();
        AtomicReference<RuntimeException> callbackFailure = new AtomicReference<>();
        try {
            return writes.execute(status -> {
                try {
                    RedemptionResult known = inspect(command);
                    if (known != null) {
                        return known;
                    }
                    var redemption = new CouponRedemption(command.couponId(), command.merchantId(), command.requestNo(),
                            command.arrivedAt());
                    var success = new Succeeded(receipt(redemption), true);
                    redemptions.insert(redemption);
                    inserted.set(true);
                    return success;
                } catch (RuntimeException failure) {
                    callbackFailure.set(failure);
                    throw failure;
                }
            });
        } catch (RuntimeException failure) {
            if (inserted.get() && !(failure instanceof UnexpectedRollbackException)) {
                LOGGER.atWarn().addKeyValue("merchant_id", command.merchantId())
                        .addKeyValue("redemption_request_no", command.requestNo())
                        .setCause(failure).log("无法确认核销提交结果");
                metrics.recordEvent(OperationalEvent.REDEMPTION_UNKNOWN);
                return Problem.OUTCOME_UNKNOWN;
            }
            RuntimeException first = callbackFailure.get() == null ? failure : callbackFailure.get();
            if (first != failure) {
                LOGGER.atWarn().addKeyValue("merchant_id", command.merchantId())
                        .addKeyValue("redemption_request_no", command.requestNo())
                        .addKeyValue("callback_failure", first.toString()).setCause(failure).log("核销回滚同时发生故障");
            }
            if (first instanceof DuplicateKeyException duplicate
                    && (MySqlFailures.isDuplicateKey(duplicate, COUPON_KEY)
                            || MySqlFailures.isDuplicateKey(duplicate, REQUEST_KEY))) {
                return replay(command);
            }
            if (MySqlFailures.isContention(first)) {
                metrics.recordEvent(OperationalEvent.REDEMPTION_LOCK_FAILURE);
            }
            if (first instanceof UnexpectedRollbackException || MySqlFailures.isTemporary(first)
                    || MySqlFailures.isContention(first)) {
                LOGGER.atWarn().addKeyValue("merchant_id", command.merchantId())
                        .addKeyValue("redemption_request_no", command.requestNo())
                        .setCause(first).log("本次核销未提交");
                return Problem.UNAVAILABLE;
            }
            throw internalError(command.merchantId(), command.requestNo(), first);
        }
    }

    /**
     * 从新事务核实已提交胜者，只读答复。原号优先于同券的另一消费。
     *
     * @param command 发生唯一键冲突的原请求
     * @return 胜者能确认的原回执或拒绝，暂不可核实时返回不可用
     * @throws IllegalStateException 复查发生内部错误
     */
    private RedemptionResult replay(RedeemCouponCommand command) {
        try {
            RedemptionResult known = reads.execute(status -> inspect(command));
            if (known != null) {
                return known;
            }
            LOGGER.atWarn().addKeyValue("merchant_id", command.merchantId())
                    .addKeyValue("redemption_request_no", command.requestNo()).log("核销冲突后暂未查到胜者");
        } catch (RuntimeException failure) {
            if (!MySqlFailures.isTemporary(failure) && !MySqlFailures.isContention(failure)) {
                throw internalError(command.merchantId(), command.requestNo(), failure);
            }
            LOGGER.atWarn().addKeyValue("merchant_id", command.merchantId())
                    .addKeyValue("redemption_request_no", command.requestNo())
                    .setCause(failure).log("无法复查核销冲突");
        }
        return Problem.UNAVAILABLE;
    }

    /**
     * 在同一专用池快照按原号、券归属、已用和到达时刻顺序检查。
     *
     * @param command 本次交易的商家、券、原号和到达时刻
     * @return 原回执或业务拒绝，通过全部检查时为空
     */
    private RedemptionResult inspect(RedeemCouponCommand command) {
        var original = redemptions.findByRequest(command.merchantId(), command.requestNo());
        if (original.isPresent()) {
            var winner = original.orElseThrow();
            return winner.couponId() == command.couponId() ? new Succeeded(receipt(winner), false)
                    : Problem.REQUEST_CONFLICT;
        }
        var terms = redemptions.findCouponTerms(command.couponId()).orElse(null);
        if (terms == null || terms.merchantId() != command.merchantId()) {
            return Problem.INVALID_COUPON;
        }
        if (redemptions.findByCoupon(command.couponId()).isPresent()) {
            return Problem.ALREADY_REDEEMED;
        }
        if (command.arrivedAt().isBefore(terms.useWindow().start())) {
            return Problem.NOT_YET_VALID;
        }
        if (!command.arrivedAt().isBefore(terms.useWindow().end())) {
            return Problem.EXPIRED;
        }
        return null;
    }

    /**
     * 按商家与原号读取已经提交的成功记录。
     *
     * @param merchantId 认证层绑定的商家
     * @param requestNo 该商家保存的原核销号
     * @return 原成功回执，确认查无时为空
     * @throws ResultUnavailableException 主库暂时无法读取或专用池借连接失败
     * @throws IllegalStateException 查询发生内部错误
     */
    @Override
    public Optional<RedemptionReceipt> findForMerchant(long merchantId, String requestNo)
            throws ResultUnavailableException {
        try {
            return reads.execute(status -> redemptions.findByRequest(merchantId, requestNo).map(this::receipt));
        } catch (RuntimeException failure) {
            if (MySqlFailures.isTemporary(failure) || MySqlFailures.isContention(failure)) {
                LOGGER.atWarn().addKeyValue("merchant_id", merchantId)
                        .addKeyValue("redemption_request_no", requestNo).setCause(failure)
                        .log("暂时无法查询核销结果");
                throw new ResultUnavailableException(failure);
            }
            throw internalError(merchantId, requestNo, failure);
        }
    }

    /**
     * 将成功行转成收银台可保存的凭据。
     *
     * @param redemption 已查询到或准备提交的成功核销行
     * @return 包含原号、券号及原到达时刻的回执
     */
    private RedemptionReceipt receipt(CouponRedemption redemption) {
        return new RedemptionReceipt(redemption.requestNo(), redemption.couponId(), redemption.redeemedAt());
    }

    /**
     * 保存数据库故障诊断并生成由核销 HTTP 层统一处理的内部异常。
     *
     * @param merchantId 该笔交易的认证商家
     * @param requestNo 用于回查的原核销号
     * @param failure 本次核销未提交或查询失败的内部原因
     * @return 保留原始原因的异常
     */
    private IllegalStateException internalError(long merchantId, String requestNo, RuntimeException failure) {
        LOGGER.atError().addKeyValue("merchant_id", merchantId).addKeyValue("redemption_request_no", requestNo)
                .setCause(failure).log("核销访问主库发生内部错误");
        return new IllegalStateException("核销访问主库发生内部错误", failure);
    }
}
