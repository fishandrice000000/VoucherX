package com.bethere.messaging;

import java.util.function.BooleanSupplier;

/** 向共用的 RocketMQ 主题投递一笔已提交的业务待办。 */
public interface BusinessMessages {
    /**
     * 从提交后的线程将业务号交给有界首投队列。
     * @param kind 消息类型
     * @param id 已提交的业务记录号
     */
    void first(String kind, String id);

    /**
     * 取得发送许可后才延期原待办；延期事务提交后投递原号。
     * @param kind 消息类型
     * @param id 待办业务号
     * @param postpone 检查并延期本笔到期记录，成功提交才返回真
     * @return Broker 已确认收悉时为真
     */
    boolean retry(String kind, String id, BooleanSupplier postpone);
}
