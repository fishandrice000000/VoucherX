package com.voucherx.coupon.grant;

import java.nio.charset.StandardCharsets;
import java.util.LinkedHashSet;
import java.util.Optional;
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
import com.voucherx.observation.ClaimPipelineMetrics;
import com.voucherx.observation.ClaimPipelineMetrics.OperationalEvent;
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
    /** 消费重投、耗尽和恢复指标。 */
    private final ClaimPipelineMetrics metrics;
    /** 评测显式启用时记录消费线程和发券许可的占用。 */
    private final Optional<GrantConsumerDiagnostics> diagnostics;
    /** 压测配置显式启用的发券节流，等待发生在业务许可与数据库事务之前。 */
    private final Optional<GrantPacing> pacing;
    /** 进程内保留最近的重投耗尽原号，跨重启由业务日志关联。 */
    private final LinkedHashSet<UUID> exhausted = new LinkedHashSet<>();
    /** 进程内重投耗尽告警的原号保留上限。 */
    private static final int EXHAUSTION_LIMIT = 4096;
    /** 当前应用已启动的消费客户端。 */
    private DefaultMQPushConsumer consumer;
    /** 应用是否已经停止接收交付。 */
    private boolean stopped;

    /**
     * 初始化消费编排，连接 Broker 由独立调度尝试。
     * @param properties Broker 路由与消费设置
     * @param grants 主库发券服务
     * @param settlements 原预占结清服务
     * @param metrics 消费交付的计量入口
     * @param diagnostics 评测诊断，常规部署为空
     * @param pacing 评测专用的定时节流，常规部署为空
     */
    RocketMqGrantConsumer(GrantDeliveryProperties properties, CouponGrantService grants,
            ReservationSettlementService settlements, ClaimPipelineMetrics metrics,
            Optional<GrantConsumerDiagnostics> diagnostics, Optional<GrantPacing> pacing) {
        this.properties = properties;
        this.grants = grants;
        this.settlements = settlements;
        this.metrics = metrics;
        this.diagnostics = diagnostics;
        this.pacing = pacing;
        this.slots = new Semaphore(properties.consumerConcurrency());
    }

    /** 独立启动消费客户端，记录已生效的消费线程数，启动异常后由后续轮次重试。 */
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
            candidate.registerMessageListener((MessageListenerConcurrently) (messages, context) -> {
                if (diagnostics.isEmpty()) {
                    return onDelivery(messages.getFirst());
                }
                var observation = diagnostics.get();
                observation.callbackEntered(context.getMessageQueue());
                try {
                    return onDelivery(messages.getFirst());
                } finally {
                    observation.callbackExited(context.getMessageQueue());
                }
            });
            candidate.start();
            consumer = candidate;
            diagnostics.ifPresent(observation -> observation.started(candidate));
            metrics.recordGrantConsumerConcurrency(candidate.getConsumeThreadMax());
            LOGGER.atInfo().addKeyValue("event", "grant_consumer_started")
                    .addKeyValue("consumer_group", properties.consumerGroup())
                    .addKeyValue("consumer_concurrency", candidate.getConsumeThreadMax())
                    .log("发券消费订阅已启动");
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
        if (pacing.isPresent()) {
            try {
                pacing.get().awaitPermit();
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                return Acknowledgement.RETRY;
            }
        }
        if (!slots.tryAcquire()) {
            return Acknowledgement.RETRY;
        }
        diagnostics.ifPresent(GrantConsumerDiagnostics::permitAcquired);
        CouponGrantResult result;
        try {
            result = grants.grantCoupon(message.claimRequestId());
        } finally {
            diagnostics.ifPresent(GrantConsumerDiagnostics::permitReleased);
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
        if (delivery.getReconsumeTimes() > 0) {
            metrics.recordEvent(OperationalEvent.MESSAGE_REDELIVERED);
        }
        try {
            String raw = new String(delivery.getBody(), StandardCharsets.UTF_8);
            requestId = UUID.fromString(raw);
            if (requestId.version() != 4 || requestId.variant() != 2 || !requestId.toString().equals(raw)) {
                throw new IllegalArgumentException("发券消息原号不合法");
            }
            if (consume(new CouponGrantMessage(requestId)) == Acknowledgement.ACKNOWLEDGE) {
                resolveExhaustion(requestId);
                LOGGER.atInfo().addKeyValue("event", "claim_message_ack").addKeyValue("claim_request_id", requestId)
                        .addKeyValue("reconsume_times", delivery.getReconsumeTimes()).log("确认发券消息消费");
                return ConsumeConcurrentlyStatus.CONSUME_SUCCESS;
            }
        } catch (RuntimeException failure) {
            LOGGER.atWarn().addKeyValue("message_id", delivery.getMsgId()).setCause(failure).log("发券消息处理未完成");
        }
        LOGGER.atDebug().addKeyValue("event", "claim_message_retry").addKeyValue("claim_request_id", requestId)
                .addKeyValue("reconsume_times", delivery.getReconsumeTimes()).log("要求 Broker 重投发券消息");
        metrics.recordEvent(OperationalEvent.MESSAGE_RETRY);
        if (delivery.getReconsumeTimes() >= properties.maxRedeliveries()) {
            recordExhaustion(requestId, delivery.getMsgId());
        }
        return ConsumeConcurrentlyStatus.RECONSUME_LATER;
    }

    /**
     * 记录客户端看见的重投耗尽。Broker 死信落队列由 Broker 监测证实。
     * @param requestId 已解析的申请号，无效消息时为空
     * @param messageId Broker 消息标识
     */
    private void recordExhaustion(UUID requestId, String messageId) {
        if (requestId != null) {
            synchronized (exhausted) {
                if (!exhausted.add(requestId)) {
                    return;
                }
                if (exhausted.size() > EXHAUSTION_LIMIT) {
                    exhausted.removeFirst();
                }
            }
        }
        metrics.recordEvent(OperationalEvent.MESSAGE_REDELIVERY_EXHAUSTED);
        LOGGER.atError().addKeyValue("event", "claim_message_exhausted").addKeyValue("message_id", messageId)
                .addKeyValue("claim_request_id", requestId).addKeyValue("consumer_group", properties.consumerGroup())
                .log("发券消息已达到死信重投上限");
    }

    /**
     * 终态确认后消除同原号的重投耗尽告警。
     * @param requestId 已确认终态的申请号
     */
    private void resolveExhaustion(UUID requestId) {
        boolean recovered;
        synchronized (exhausted) {
            recovered = exhausted.remove(requestId);
        }
        if (recovered) {
            metrics.recordEvent(OperationalEvent.MESSAGE_EXHAUSTION_RECOVERED);
            LOGGER.atInfo().addKeyValue("event", "claim_message_exhaustion_recovered")
                    .addKeyValue("claim_request_id", requestId).log("达到重投上限的申请已取得主库终态");
        }
    }

    /** 关闭 Broker 的交付入口，并清空当前消费并发指标。 */
    @PreDestroy
    synchronized void stopSubscription() {
        stopped = true;
        if (consumer != null) {
            consumer.shutdown();
            metrics.recordGrantConsumerConcurrency(0);
        }
    }
}
