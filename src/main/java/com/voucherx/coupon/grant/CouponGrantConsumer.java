package com.voucherx.coupon.grant;

/**
 * RocketMQ 的消费入口。首次与重复消息在借普通池连接前共用发券并发名额，释放数据库资源后依据主库终态决定结清与确认。
 */
public interface CouponGrantConsumer {

    /**
     * 取得终态后尝试按原版本结清，Redis 暂不可用时巡检可补做。未取得并发名额、主库不可读或提交未确认时交给 MQ 按原号重试。
     *
     * @param message Broker 此次交付的发券消息
     * @return 确认本次消费或要求 Broker 重投
     */
    Acknowledgement consume(CouponGrantMessage message);

    /**
     * 适配器应返回给 RocketMQ 的消费意见。
     */
    public enum Acknowledgement {
        /**
         * 已有可信的主库发券终态，可以确认这次消费。
         */
        ACKNOWLEDGE,

        /**
         * 本次无法结束，按原号重投，超出重试上限交死信处理。
         */
        RETRY
    }
}
