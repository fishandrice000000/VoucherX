package com.bethere.order.lock;

import java.util.Optional;
import java.util.UUID;

/**
 * 普通池内一次锁票尝试的短事务边界。按原号锁定申请，依次复核已有终态、入场截止和账号限领。入场截止按锁定待处理行后另一次 SQL 读取的 MySQL 时间判断，本次验证通过后允许库存锁等待跨过截止。锁等待超时须回滚整笔事务并释放连接。
 */
public interface OrderLockTransaction {

    /**
     * 对申请所属场次的指定桶条件扣一张，与建单及待处理转成功一起提交。遇限领唯一键冲突须回滚此次扣桶，再以新事务核对胜者。
     *
     * @param purchaseRequestId 准备处理的原申请号
     * @param bucketNo 已按场次桶数选出的候选号
     * @return 已确认结果或需要重试的原因，仅本桶条件扣减未命中且应继续选桶时为空
     */
    Optional<OrderLockResult> tryBucket(UUID purchaseRequestId, int bucketNo);

    /**
     * 调用前须在主库新建的同一快照中确认该场次全部桶无余额。写售罄前再次锁定申请并依次复核终态、入场截止与已领事实。
     *
     * @param purchaseRequestId 与这次场次级售罄证据对应的待处理申请号
     * @return 本次确认的终态或仍须重试的原因
     */
    OrderLockResult finishIfSoldOut(UUID purchaseRequestId);
}
