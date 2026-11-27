package com.voucherx.claim;

import java.util.Optional;
import java.util.UUID;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;

import com.voucherx.common.ResultUnavailableException;
import com.voucherx.coupon.UserCoupon;
import com.voucherx.coupon.UserCouponMapper;

/**
 * 从普通池的同一个主库快照读取申请与成功券，先核对归属，再生成调用方可见的原号详情。
 */
@Service
final class MySqlClaimQueryService implements ClaimQueryService {

    /** 记录无法从主库确认结果的申请号和实际原因。 */
    private static final Logger LOGGER = LoggerFactory.getLogger(MySqlClaimQueryService.class);

    /** 按全局申请号点查主库。 */
    private final ClaimRequestMapper requests;

    /** 在同一快照中读取成功申请的来源券。 */
    private final UserCouponMapper coupons;

    /** 与调用方隔离的短只读事务。 */
    private final TransactionTemplate reads;

    /**
     * 将两次读取绑定到普通池的同一主库快照。
     *
     * @param requests 申请表 Mapper
     * @param coupons 用户券 Mapper
     * @param manager 管理普通池的事务管理器
     */
    MySqlClaimQueryService(ClaimRequestMapper requests, UserCouponMapper coupons, PlatformTransactionManager manager) {
        this.requests = requests;
        this.coupons = coupons;
        this.reads = new TransactionTemplate(manager);
        this.reads.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
        this.reads.setIsolationLevel(TransactionDefinition.ISOLATION_REPEATABLE_READ);
        this.reads.setReadOnly(true);
    }

    /**
     * 按本人账号查原申请。其他账号的同号记录也返回空。
     *
     * @param userId 认证用户编号
     * @param requestId 客户端原申请号
     * @return 本人已有的申请详情，查无本人记录时为空
     * @throws ResultUnavailableException 主库读取失败或成功申请缺少归属匹配的原券
     */
    @Override
    public Optional<ClaimDetails> findForUser(long userId, UUID requestId) throws ResultUnavailableException {
        return Optional.ofNullable(lookup(userId, null, requestId).claim());
    }

    /**
     * 复查提交用的全局申请号，命中时同时核对用户和活动。
     *
     * @param userId 认证用户编号
     * @param activityId 本次提交的活动
     * @param requestId 客户端原申请号
     * @return 归属匹配的原申请，主库查无该号时为空
     * @throws ClaimRequestConflictException 同号属于其他用户或活动
     * @throws ResultUnavailableException 主库读取失败或成功申请缺少归属匹配的原券
     */
    @Override
    public Optional<ClaimDetails> findForSubmission(long userId, long activityId, UUID requestId)
            throws ClaimRequestConflictException, ResultUnavailableException {
        Lookup lookup = lookup(userId, activityId, requestId);
        if (lookup.conflict()) {
            throw new ClaimRequestConflictException();
        }
        return Optional.ofNullable(lookup.claim());
    }

    /**
     * 在新只读事务中读取一笔申请。归属匹配时，按状态补齐原券或失败原因。
     *
     * @param userId 查询对应的可信账号
     * @param activityId 需要同时核对的活动，仅用户查询时为空
     * @param requestId 原申请号
     * @return 查询完成后可用于答复的结果
     * @throws ResultUnavailableException 未取得可信主库详情
     */
    private Lookup lookup(long userId, Long activityId, UUID requestId) throws ResultUnavailableException {
        try {
            return reads.execute(status -> {
                ClaimRequest claim = requests.findById(requestId).orElse(null);
                if (claim == null) {
                    return new Lookup(null, false);
                }
                var reservation = claim.reservation();
                if (reservation.userId() != userId || (activityId != null && reservation.activityId() != activityId)) {
                    return new Lookup(null, true);
                }
                UserCoupon coupon = null;
                if (claim.status() == ClaimStatus.SUCCEEDED) {
                    coupon = coupons.findByClaimRequest(requestId).filter(value -> value.matchesSource(reservation))
                            .orElseThrow(() -> new IllegalStateException("成功申请缺少归属一致的来源券"));
                }
                return new Lookup(new ClaimDetails(requestId, reservation.activityId(), claim.status(), coupon,
                        claim.failureReason()), false);
            });
        } catch (RuntimeException failure) {
            LOGGER.atWarn().addKeyValue("claim_request_id", requestId).setCause(failure)
                    .log("无法从主库核实申请详情");
            throw new ResultUnavailableException(failure);
        }
    }

    /**
     * 保存一次已完成的原号查回，归属冲突时只保留冲突标记。
     *
     * @param claim 归属相符的详情，查无或归属冲突时为空
     * @param conflict 是否查到同号的另一归属
     */
    private record Lookup(ClaimDetails claim, boolean conflict) {
    }
}
