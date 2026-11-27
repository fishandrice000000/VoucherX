package com.voucherx.coupon.grant;

import java.nio.charset.StandardCharsets;
import java.util.UUID;
import java.util.concurrent.Semaphore;

import org.apache.rocketmq.client.consumer.DefaultMQPushConsumer;
import org.apache.rocketmq.client.consumer.listener.ConsumeConcurrentlyStatus;
import org.apache.rocketmq.client.consumer.listener.MessageListenerConcurrently;
import org.apache.rocketmq.client.exception.MQClientException;
import org.apache.rocketmq.common.consumer.ConsumeFromWhere;
import org.apache.rocketmq.common.message.MessageExt;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import com.voucherx.common.ResultUnavailableException;
import com.voucherx.reservation.ReservationSettlementService;

import jakarta.annotation.PreDestroy;

/** 将 RocketMQ 的并发交付送入已验收的发券事务，以主库终态确认消费。 */
@Component
final class RocketMqGrantConsumer implements CouponGrantConsumer {
    /** 消费、未完成结清及死信诊断。 */
    private static final Logger LOGGER = LoggerFactory.getLogger(RocketMqGrantConsumer.class);
    /** 消费和路由配置。 */
    private final GrantDeliveryProperties properties;
    /** 进入任何发券主库读取之前需要取得的并发名额。 */
    private final Semaphore slots;
    /** 按原号发券或查回业务事实。 */
    private final CouponGrantService grants;
    /** 按该事实处理 Redis 原版占用。 */
    private final ReservationSettlementService settlements;
    /** 当前应用已启动的消费客户端。 */
    private DefaultMQPushConsumer consumer;
    /** 应用是否已经停止接收交付。 */
    private boolean stopped;

    /**
     * 初始化消费编排，连接 Broker 由独立调度尝试。
     * @param properties Broker 路由与消费设置
     * @param grants 主库发券服务
     * @param settlements 原预占结清服务
     */
    RocketMqGrantConsumer(GrantDeliveryProperties properties, CouponGrantService grants,
            ReservationSettlementService settlements) {
        this.properties = properties;
        this.grants = grants;
        this.settlements = settlements;
        this.slots = new Semaphore(properties.consumerConcurrency());
    }

    /** 独立启动消费客户端，启动异常后由后续轮次重试。 */
    @Scheduled(fixedDelayString = "${voucherx.claim.delivery.connect-delay}")
    synchronized void startSubscription() {
        if (!properties.enabled() || stopped || consumer != null) {
            return;
        }
        var candidate = new DefaultMQPushConsumer(properties.consumerGroup());
        candidate.setNamesrvAddr(properties.nameserver());
        candidate.setVipChannelEnabled(false);
        candidate.setConsumeMessageBatchMaxSize(1);
        candidate.setConsumeThreadMin(properties.consumerConcurrency());
        candidate.setConsumeThreadMax(properties.consumerConcurrency());
        candidate.setMaxReconsumeTimes(properties.maxRedeliveries());
        candidate.setConsumeFromWhere(ConsumeFromWhere.CONSUME_FROM_FIRST_OFFSET);
        try {
            candidate.subscribe(properties.topic(), "*");
            candidate.registerMessageListener(
                    (MessageListenerConcurrently) (messages, context) -> onDelivery(messages.getFirst()));
            candidate.start();
            consumer = candidate;
        } catch (MQClientException | RuntimeException failure) {
            candidate.shutdown();
            LOGGER.atWarn().setCause(failure).log("发券消费订阅待重试");
        }
    }

    /**
     * 处理一次消息交付，无法取得可信终态时保留原号由 Broker 重投。
     * @param message Broker 交付的原号
     * @return 确认或重投建议
     */
    @Override
    public Acknowledgement consume(CouponGrantMessage message) {
        if (!slots.tryAcquire()) {
            return Acknowledgement.RETRY;
        }
        CouponGrantResult result;
        try {
            result = grants.grantCoupon(message.claimRequestId());
        } finally {
            slots.release();
        }
        if (!(result instanceof CouponGrantResult.Terminal terminal)) {
            return Acknowledgement.RETRY;
        }
        try {
            settlements.settle(terminal);
        } catch (ResultUnavailableException | RuntimeException failure) {
            LOGGER.atWarn().addKeyValue("claim_request_id", message.claimRequestId()).setCause(failure)
                    .log("已确认发券终态，保留未完成的 Redis 维护");
        }
        return Acknowledgement.ACKNOWLEDGE;
    }

    /**
     * 解析消息载荷并把本次业务意见交给 RocketMQ。
     * @param delivery 实际交付的单条消息
     * @return Broker 消费响应
     */
    private ConsumeConcurrentlyStatus onDelivery(MessageExt delivery) {
        UUID requestId = null;
        try {
            String raw = new String(delivery.getBody(), StandardCharsets.UTF_8);
            requestId = UUID.fromString(raw);
            if (requestId.version() != 4 || requestId.variant() != 2 || !requestId.toString().equals(raw)) {
                throw new IllegalArgumentException("发券消息原号不合法");
            }
            if (consume(new CouponGrantMessage(requestId)) == Acknowledgement.ACKNOWLEDGE) {
                LOGGER.atInfo().addKeyValue("claim_request_id", requestId).log("确认发券消息消费");
                return ConsumeConcurrentlyStatus.CONSUME_SUCCESS;
            }
        } catch (RuntimeException failure) {
            LOGGER.atWarn().addKeyValue("message_id", delivery.getMsgId()).setCause(failure).log("发券消息处理未完成");
        }
        if (delivery.getReconsumeTimes() >= properties.maxRedeliveries()) {
            LOGGER.atError().addKeyValue("message_id", delivery.getMsgId()).addKeyValue("claim_request_id", requestId)
                    .addKeyValue("consumer_group", properties.consumerGroup()).log("发券消息已达到死信重投上限");
        }
        return ConsumeConcurrentlyStatus.RECONSUME_LATER;
    }

    /** 关闭 Broker 的交付入口。 */
    @PreDestroy
    synchronized void stopSubscription() {
        stopped = true;
        if (consumer != null) {
            consumer.shutdown();
        }
    }
}
