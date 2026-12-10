package com.bethere.order.lock;

import com.bethere.purchase.PurchaseHandoff.Application;

/**
 * 消费者的锁票入口。先查主库终态，再协调有界的单桶尝试。预算为一时先从正余额快照选桶，预算更多时先尝试首桶。
 * 扣减未命中后读取新快照，只有整场无正余额才能进入售罄复核。
 */
public interface OrderLockService {

    /**
     * 按原号处理首投或重投，同一号的成功重放必须返回同一订单。预算耗尽或主库结果不明时保留待处理事实，交消费者重试。
     *
     * @param application 锁票消息中已经受理的申请号
     * @return 已确认的原终态或本次需要稍后重试的原因
     */
    OrderLockResult lockTicket(Application application);
}
