package com.voucherx.coupon.grant;

import java.util.Optional;
import java.util.UUID;

/**
 * 普通池内一次发券尝试的短事务边界。按原号锁定申请，依次复核已有终态、用券截止和账号限领。用券截止按锁定待处理行后另一次 SQL 读取的 MySQL 时间判断，本次验证通过后允许库存锁等待跨过截止。锁等待超时须回滚整笔事务并释放连接。
 */
public interface CouponGrantTransaction {

    /**
     * 对申请所属活动的指定桶条件扣一张，与插券及待处理转成功一起提交。遇限领唯一键冲突须回滚此次扣桶，再以新事务核对胜者。
     *
     * @param claimRequestId 准备处理的原申请号
     * @param bucketNo 已按活动桶数选出的候选号
     * @return 已确认结果或需要重试的原因，仅本桶条件扣减未命中且应继续选桶时为空
     */
    Optional<CouponGrantResult> tryBucket(UUID claimRequestId, int bucketNo);

    /**
     * 调用前须在主库新建的同一快照中确认该活动全部桶无余额。写售罄前再次锁定申请并依次复核终态、用券截止与已领事实。
     *
     * @param claimRequestId 与这次活动级售罄证据对应的待处理申请号
     * @return 本次确认的终态或仍须重试的原因
     */
    CouponGrantResult finishIfSoldOut(UUID claimRequestId);
}
