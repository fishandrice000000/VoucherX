package com.bethere.messaging;

import com.bethere.payment.PaymentConfirmed;
import com.bethere.order.lock.OrderLockProducer.SendResult;

/** 已提交的支付事件使用与锁票相同的发送保护和持久化 Broker。 */
public interface BusinessMessages {
    /**
     * 向 Broker 同步发送不可变资金事实，调用线程在数据库事务之外等待。
     * @param event 已提交的原事件
     * @param first 是否为提交后的首投
     * @return Broker 对本次存储的确认结果
     */
    SendResult sendPaymentConfirmed(PaymentConfirmed event, boolean first);
}
