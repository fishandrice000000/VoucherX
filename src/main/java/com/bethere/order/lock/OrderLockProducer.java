package com.bethere.order.lock;

/**
 * 向 RocketMQ 投递已受理申请号。首次投递与到期补发共享本进程的 RocketMQ 熔断器，实际发送前每笔只取得一份许可。
 */
public interface OrderLockProducer {

    /**
     * 为尚未登记的完整购票申请同步申请发送许可并等待刷盘回执。
     * @param message 原号
     * @param application 包含全部原占用信息的签名属性
     * @return 本次投递能否确认，未获许可不发消息
     */
    SendResult sendApplication(OrderLockMessage message, String application);

    /**
     * 恢复实际进入死信的申请。
     * @param message 原申请号
     * @param application 完整签名消息
     * @param round 本次已领取的恢复轮次
     * @return 同步发送结果
     */
    SendResult redrive(OrderLockMessage message, String application, int round);

    /**
     * 绑定一条锁票消息及一份熔断许可。首投和补发遵循同一套 Broker 确认口径。
     */
    public interface SendPermit extends AutoCloseable {

        /**
         * 凭当前许可向 Broker 发送绑定的消息一次，报告同一次实际调用的结果。调用方在本次发送结果未知时保留待处理状态。
         *
         * @return 确认已送达、确定未发出或发送确认未知
         * @throws IllegalStateException 本许可已经用于发送或已被关闭
         */
        SendResult send();

        /**
         * 结束本次许可。尚未实际尝试发送时归还试探名额，已完成发送时关闭不会再次计数。
         */
        @Override
        void close();
    }

    /**
     * 一次实际尝试向 Broker 投递的结果。
     */
    public enum SendResult {
        /**
         * Broker 已确认接收。
         */
        CONFIRMED,

        /**
         * 连接等原因导致消息确定未发出。
         */
        NOT_SENT,

        /** 开路或试探名额不足。本次在访问 Broker 前延期。 */
        BREAKER_REJECTED,

        /**
         * 已发出但未收到可靠确认，原号可能已到达消费者。
         */
        CONFIRMATION_UNKNOWN
    }
}
