package com.bethere.order.lock;

import java.util.Optional;
import java.util.UUID;

/**
 * 普通池内一次锁票尝试的短事务边界。按原号锁定申请，依次复核已有终态、账号购票资格和付款窗口。建单时再次按主库时间校验。锁等待超时须回滚整笔事务并释放连接。
 */
public interface OrderLockTransaction {

    /**
     * 首次处理时已确认的固定选桶参数，供事务结束后查询候选桶。
     * @param sessionId 申请所属场次
     * @param bucketCount 发布时确定的桶数
     * @param firstBucket 按账号选定的首桶号
     */
    record BucketRoute(long sessionId, int bucketCount, int firstBucket) {
    }

    /**
     * 首次事务的处理结果。需要在事务外选候选桶时，结果为空且提供路由。
     * @param result 已知终态或需重投的结果
     * @param route 从已锁申请取得的路由，未执行选桶时为空
     */
    record FirstAttempt(Optional<OrderLockResult> result, BucketRoute route) {
    }

    /**
     * 在同一事务锁申请、复核资格、取场次桶数并尝试首桶。只允许扣一次时先返回路由，供调用方在新快照选桶。
     * @param requestId 原申请号
     * @param selectCandidateFirst 是否须先查询有余额的候选桶
     * @return 已确认结果，或在事务外继续选桶所需的路由
     */
    FirstAttempt tryFirstBucket(UUID requestId, boolean selectCandidateFirst);

    /**
     * 对申请所属场次的指定桶条件扣一张，与建单及待处理转成功一起提交。同场账号唯一键冲突时查回胜方并回滚本次扣桶。
     *
     * @param purchaseRequestId 准备处理的原申请号
     * @param bucketNo 已按场次桶数选出的候选号
     * @return 已确认结果或需要重试的原因，仅本桶条件扣减未命中且应继续选桶时为空
     */
    Optional<OrderLockResult> tryBucket(UUID purchaseRequestId, int bucketNo);

    /**
     * 调用前须在主库新建的同一快照中确认该场次全部桶无余额。写售罄前再次锁定申请并依次复核终态、账号购票资格与付款窗口。
     *
     * @param purchaseRequestId 与这次场次级售罄证据对应的待处理申请号
     * @return 本次确认的终态或仍须重试的原因
     */
    OrderLockResult finishIfSoldOut(UUID purchaseRequestId);
}
