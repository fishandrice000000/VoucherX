package com.bethere.order.lock;

import java.nio.charset.StandardCharsets;
import com.bethere.purchase.PurchaseHandoff;
import com.bethere.purchase.PurchaseRegistrationService;
import java.util.LinkedHashSet;
import java.util.Optional;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.stream.Collectors;
import com.bethere.messaging.BusinessHandler;
import java.util.UUID;
import java.util.LinkedHashMap;
import com.bethere.messaging.ConsumerSettings;
import com.bethere.messaging.ConsumerSettings.Subscription;
import com.bethere.messaging.ConsumerDataSource;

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

import com.bethere.common.ResultUnavailableException;
import com.bethere.observation.PurchasePipelineMetrics;
import com.bethere.observation.PurchasePipelineMetrics.OperationalEvent;
import com.bethere.reservation.ReservationSettlementService;

import jakarta.annotation.PreDestroy;

/** 将 RocketMQ 的并发交付送入已验收的锁票事务，以主库终态确认消费。 */
@Component
final class RocketMqLockConsumer implements OrderLockConsumer {
    /** 本场显式开启才注入的隔离实验探针。 */
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private com.bethere.eval.ExperimentProbe experiment;

    /** 按消息标签选择支付与出票的持久化处理器。 */
    private final Map<String, BusinessHandler> handlers;
    /** 消费、未完成结清及死信诊断。 */
    private static final Logger LOGGER = LoggerFactory.getLogger(RocketMqLockConsumer.class);
    /** 消费和路由配置。 */
    private final LockDeliveryProperties properties;
    /** 按模式确定回调线程和物理连接归属。 */
    private final ConsumerSettings settings;
    /** 按原号锁票或查回业务事实。 */
    private final OrderLockService locks;
    /** 按该事实处理 Redis 原版占用。 */
    private final ReservationSettlementService settlements;
    /** 消费重投、耗尽和恢复指标。 */
    private final PurchasePipelineMetrics metrics;
    /** 评测显式启用时记录消费线程和锁票许可的占用。 */
    private final Optional<LockConsumerDiagnostics> diagnostics;
    /** 压测配置显式启用的锁票节流，等待发生在业务许可与数据库事务之前。 */
    private final Optional<LockPacing> pacing;
    /** 进程内保留最近的重投耗尽原号，跨重启由业务日志关联。 */
    private final LinkedHashSet<UUID> exhausted = new LinkedHashSet<>();
    /** 进程内重投耗尽告警的原号保留上限。 */
    private static final int EXHAUSTION_LIMIT = 4096;
    /** 完整消息的认证和解码规则。 */
    private final PurchaseHandoff handoff;
    /** 复用购票池的合批登记服务，提交后在本次交付内继续锁票。 */
    private final PurchaseRegistrationService registration;
    /** 当前应用已启动的消费客户端。 */
    private final Map<String, DefaultMQPushConsumer> consumers = new LinkedHashMap<>();
    /** 应用是否已经停止接收交付。 */
    private boolean stopped;

    /**
     * 初始化消费编排，连接 Broker 由独立调度尝试。
     * @param properties Broker 路由与消费设置
     * @param settings 各消费组资源配置
     * @param locks 主库锁票服务
     * @param settlements 原预占结清服务
     * @param metrics 消费交付的计量入口
     * @param diagnostics 评测诊断，常规部署为空
     * @param handoff 签名申请解码器
     * @param registration 购票申请登记事务
     * @param handlers 按业务号核实结果的具名处理器
     * @param pacing 评测专用的定时节流，常规部署为空
     */
    RocketMqLockConsumer(LockDeliveryProperties properties, ConsumerSettings settings, OrderLockService locks,
            ReservationSettlementService settlements, PurchasePipelineMetrics metrics,
            Optional<LockConsumerDiagnostics> diagnostics, Optional<LockPacing> pacing,
            List<BusinessHandler> handlers, PurchaseHandoff handoff, PurchaseRegistrationService registration) {
        this.handoff = handoff;
        this.registration = registration;
        this.handlers = handlers.stream()
                .collect(Collectors.toUnmodifiableMap(BusinessHandler::kind, Function.identity()));
        this.properties = properties;
        this.locks = locks;
        this.settlements = settlements;
        this.metrics = metrics;
        this.diagnostics = diagnostics;
        this.pacing = pacing;
        this.settings = settings;
    }

    /** 独立启动消费客户端，记录已生效的消费线程数，启动异常后由后续轮次重试。 */
    @Scheduled(fixedDelayString = "${bethere.purchase.delivery.connect-delay}")
    synchronized void startSubscription() {
        if (!properties.enabled() || stopped) {
            return;
        }
        for (Subscription subscription : settings.subscriptions(properties)) {
            if (!consumers.containsKey(subscription.group())) {
                start(subscription);
            }
        }
    }

    /**
     * 从 Broker 入口按组过滤标签，组内 SDK 回调线程数就是业务并发上限。
     * @param subscription 当前模式的一个订阅
     */
    private void start(Subscription subscription) {
        var candidate = new DefaultMQPushConsumer(subscription.group());
        candidate.setNamesrvAddr(properties.nameserver());
        candidate.setVipChannelEnabled(false);
        candidate.setConsumeMessageBatchMaxSize(1);
        candidate.setConsumeThreadMin(subscription.concurrency());
        candidate.setConsumeThreadMax(subscription.concurrency());
        candidate.setMaxReconsumeTimes(properties.maxRedeliveries());
        candidate.setConsumeFromWhere(ConsumeFromWhere.CONSUME_FROM_FIRST_OFFSET);
        var observation = diagnostics.map(d -> d.group(subscription.group())).orElse(null);
        try {
            candidate.subscribe(properties.topic(), subscription.tag());
            candidate.registerMessageListener((MessageListenerConcurrently) (messages, context) -> {
                var message = messages.getFirst();
                if (observation != null) {
                    observation.callbackEntered(context.getMessageQueue());
                }
                try {
                    return dispatch(subscription, message);
                } finally {
                    if (observation != null) {
                        observation.callbackExited(context.getMessageQueue());
                    }
                }
            });
            candidate.start();
            consumers.put(subscription.group(), candidate);
            if (observation != null) {
                observation.started(candidate);
            }
            metrics.recordLockConsumerConcurrency(
                    consumers.values().stream().mapToInt(DefaultMQPushConsumer::getConsumeThreadMax).sum());
            LOGGER.atInfo().addKeyValue("event", "lock_consumer_started")
                    .addKeyValue("consumer_group", candidate.getConsumerGroup()).addKeyValue("tag", subscription.tag())
                    .addKeyValue("consumer_concurrency", candidate.getConsumeThreadMax()).log("业务消费订阅已启动");
        } catch (MQClientException | RuntimeException failure) {
            candidate.shutdown();
            LOGGER.atWarn().addKeyValue("consumer_group", subscription.group()).setCause(failure).log("消费订阅待重试");
        }
    }

    /**
     * 校验交付标签，在组内回调线程进入正确的主库事务资源。
     * @param subscription 当前监听器绑定的订阅
     * @param message Broker 交付的单条消息
     * @return 业务提交后的确认或重投建议
     */
    ConsumeConcurrentlyStatus dispatch(Subscription subscription, MessageExt message) {
        if (!subscription.accepts(message.getTags())) {
            return ConsumeConcurrentlyStatus.RECONSUME_LATER;
        }
        return settings.mode() == ConsumerSettings.Mode.SHARED ? observe(message)
                : ConsumerDataSource.deliver(subscription.tag(), () -> observe(message));
    }

    /**
     * 处理一次消息交付，无法取得可信终态时保留原号由 Broker 重投。
     * @param message Broker 交付的原号
     * @return 确认或重投建议
     */
    @Override
    public Acknowledgement consume(OrderLockMessage message) {
        if (pacing.isPresent()) {
            try {
                pacing.get().awaitPermit();
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                return Acknowledgement.RETRY;
            }
        }
        OrderLockResult result = locks.lockTicket(message.purchaseRequestId());
        if (!(result instanceof OrderLockResult.Terminal terminal)) {
            return Acknowledgement.RETRY;
        }
        try {
            settlements.settle(terminal);
        } catch (ResultUnavailableException | RuntimeException failure) {
            LOGGER.atWarn().addKeyValue("purchase_request_id", message.purchaseRequestId()).setCause(failure)
                    .log("已确认锁票终态，保留未完成的 Redis 维护");
        }
        return Acknowledgement.ACKNOWLEDGE;
    }

    /**
     * 按消息标签区分已确认和待重投的消费，观察本组处理结果。
     * @param delivery 平台内部消息
     * @return 消费者向 Broker 返回的结果
     */
    private ConsumeConcurrentlyStatus observe(MessageExt delivery) {
        var result = onDelivery(delivery);
        if (experiment != null && result == ConsumeConcurrentlyStatus.CONSUME_SUCCESS) {
            experiment.event("message_applied", "kind", delivery.getTags(),
                    "businessId", new String(delivery.getBody(), StandardCharsets.UTF_8),
                    "msgId", delivery.getMsgId(), "delivery", delivery.getUserProperty("BT_DELIVERY"));
        }
        metrics.recordMessage(delivery.getTags(), "consume", result.name());
        return result;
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
            if (experiment != null) {
                experiment.event("broker_store", "kind", delivery.getTags(), "businessId", raw,
                        "brokerMs", delivery.getStoreTimestamp(), "msgId", delivery.getMsgId(),
                        "delivery", delivery.getUserProperty("BT_DELIVERY"), "queueId", delivery.getQueueId(),
                        "queueOffset", delivery.getQueueOffset(), "brokerHost", delivery.getStoreHost().toString(),
                        "generation", delivery.getUserProperty("BT_GENERATION"), "reconsume",
                        delivery.getReconsumeTimes());
            }
            if (!"LOCK_ORDER".equals(delivery.getTags())) {
                var handler = handlers.get(delivery.getTags());
                if (handler == null) {
                    return ConsumeConcurrentlyStatus.RECONSUME_LATER;
                }
                return handler.handle(raw) ? ConsumeConcurrentlyStatus.CONSUME_SUCCESS
                        : ConsumeConcurrentlyStatus.RECONSUME_LATER;
            }
            requestId = UUID.fromString(raw);
            if (requestId.version() != 4 || requestId.variant() != 2 || !requestId.toString().equals(raw)) {
                throw new IllegalArgumentException("锁票消息原号不合法");
            }
            String application = delivery.getUserProperty(PurchaseHandoff.APPLICATION);
            if (application != null) {
                var original = handoff.decode(requestId, application);
                // 写线程只登记，禁止从消费回调再次首投。登记期间不占用锁票连接。
                var result = ConsumerDataSource.deliver(null,
                        () -> registration.accept(original.command(), original.hold(), original.server()));
                if (!(result instanceof PurchaseRegistrationService.Registered)) {
                    return retry(delivery, requestId);
                }
            }
            if (consume(new OrderLockMessage(requestId)) == Acknowledgement.ACKNOWLEDGE) {
                resolveExhaustion(requestId);
                LOGGER.atInfo().addKeyValue("event", "purchase_message_ack")
                        .addKeyValue("purchase_request_id", requestId)
                        .addKeyValue("reconsume_times", delivery.getReconsumeTimes()).log("确认锁票消息消费");
                return ConsumeConcurrentlyStatus.CONSUME_SUCCESS;
            }
        } catch (RuntimeException failure) {
            LOGGER.atWarn().addKeyValue("message_id", delivery.getMsgId()).setCause(failure).log("锁票消息处理未完成");
        }
        LOGGER.atDebug().addKeyValue("event", "purchase_message_retry").addKeyValue("purchase_request_id", requestId)
                .addKeyValue("reconsume_times", delivery.getReconsumeTimes()).log("要求 Broker 重投锁票消息");
        return retry(delivery, requestId);
    }

    /**
     * 登记或锁票尚未得到可信结果时保留同一条消息，并在最后一次失败登记告警。
     * @param delivery 当前交付
     * @param requestId 可识别的原号
     * @return 请求 Broker 重新交付
     */
    private ConsumeConcurrentlyStatus retry(MessageExt delivery, UUID requestId) {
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
        LOGGER.atError().addKeyValue("event", "purchase_message_exhausted").addKeyValue("message_id", messageId)
                .addKeyValue("purchase_request_id", requestId)
                .addKeyValue("consumer_group", settings.subscriptions(properties).getFirst().group())
                .log("锁票消息已达到死信重投上限");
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
            LOGGER.atInfo().addKeyValue("event", "purchase_message_exhaustion_recovered")
                    .addKeyValue("purchase_request_id", requestId).log("达到重投上限的申请已取得主库终态");
        }
    }

    /** 关闭 Broker 的交付入口，并清空当前消费并发指标。 */
    @PreDestroy
    synchronized void stopSubscription() {
        stopped = true;
        consumers.values().forEach(DefaultMQPushConsumer::shutdown);
        consumers.clear();
        metrics.recordLockConsumerConcurrency(0);
    }
}
