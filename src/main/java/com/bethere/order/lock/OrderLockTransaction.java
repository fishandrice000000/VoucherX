package com.bethere.order.lock;

import com.bethere.purchase.PurchaseHandoff.Application;

import java.util.Optional;

/**
 * 锁票池一次单桶写事务。按场次取得共享锁，依次复核已有终态、入场截止和账号限领。扣桶后按 MySQL 当前时间再次判断完整付款窗口，等待期间越过截止就撤销扣桶。锁等待超时须回滚整笔事务并释放连接。
 */
public interface OrderLockTransaction {

    /**
     * 对申请所属场次的指定桶条件扣一张，与唯一原号订单一起提交。限购冲突时保留胜方原号，撤销扣桶再写失败。原号冲突整笔回滚后重查。
     *
     * @param application 准备处理的原申请号
     * @param bucketNo 已按场次桶数选出的候选号
     * @return 已确认结果或需要重试的原因，仅本桶条件扣减未命中且应继续选桶时为空
     */
    Optional<OrderLockResult> tryBucket(Application application, int bucketNo);

    /**
     * 调用前须在主库新建的同一快照中确认该场次全部桶无余额。写售罄前锁定场次版本并依次复核终态、入场截止与已领事实。
     *
     * @param application 与这次场次级售罄证据对应的待处理申请号
     * @return 本次确认的终态或仍须重试的原因
     */
    OrderLockResult finishIfSoldOut(Application application);
}
