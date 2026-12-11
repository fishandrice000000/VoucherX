package com.bethere.order.lock;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Optional;
import java.util.concurrent.TimeUnit;

import org.apache.rocketmq.client.exception.MQClientException;
import org.apache.rocketmq.client.producer.DefaultMQProducer;
import org.apache.rocketmq.client.producer.SendStatus;
import org.apache.rocketmq.common.message.Message;
import org.apache.rocketmq.remoting.exception.RemotingConnectException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import com.bethere.admission.CircuitBreaker;
import com.bethere.purchase.PurchaseHandoff;
import com.bethere.messaging.BusinessMessages;
import com.bethere.payment.PaymentConfirmed;
import tools.jackson.databind.ObjectMapper;
import org.springframework.beans.factory.annotation.Qualifier;
import com.bethere.observation.PurchasePipelineMetrics;
import com.bethere.observation.TicketMetrics.CallOutcome;
import com.bethere.observation.TicketMetrics.Operation;

import jakarta.annotation.PreDestroy;

/** 使用同一熔断器处理首次发送和到期补发，每次许可最多调用一次 Broker 发送。 */
@Component
final class RocketMqLockProducer implements OrderLockProducer, BusinessMessages {
    /** 本场显式开启才注入的隔离实验探针。 */
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private com.bethere.eval.ExperimentProbe experiment;

    /** 启动时核实单 Broker 实际刷盘模式后才允许同步受理。 */
    private volatile boolean verified;
    /** 首投拒绝、发送答复及原号的诊断日志。 */
    private static final Logger LOGGER = LoggerFactory.getLogger(RocketMqLockProducer.class);
    /** Broker 路由及等待限额。 */
    private final LockDeliveryProperties properties;
    /** 支付成功事件使用的版本化 JSON 编解码。 */
    private final ObjectMapper json;
    /** 首投与补发共用的发送熔断器。 */
    private final CircuitBreaker breaker;
    /** 记录实际调用及本地拒绝。 */
    private final PurchasePipelineMetrics metrics;
    /** 中断评测给当前 JVM 分配的代次；空值时沿用正常消息属性。 */
    private final String evaluationGeneration;
    /** 已成功启动的发送客户端。 */
    private volatile DefaultMQProducer producer;
    /** 客户端是否进入关闭阶段。 */
    private volatile boolean stopped;

    /**
     * 准备非阻塞首投入口和独立发送熔断器。
     * @param properties 锁票发送配置
     * @param metrics 依赖指标
     * @param breaker 锁票和支付事件共用的发送保护
     * @param json 支付成功消息的 JSON 编解码
     * @param evaluationGeneration 评测启动器传入的进程代次，默认空字符串
     */
    RocketMqLockProducer(LockDeliveryProperties properties, PurchasePipelineMetrics metrics,
            @Qualifier("rocketMqBreaker") CircuitBreaker breaker, ObjectMapper json,
            @Value("${bethere.eval.delivery-generation:}") String evaluationGeneration) {
        this.evaluationGeneration = evaluationGeneration;
        this.properties = properties;
        this.metrics = metrics;
        this.breaker = breaker;
        this.json = json;
        LOGGER.atDebug().addKeyValue("event", "lock_breaker_created")
                .addKeyValue("breaker_id", System.identityHashCode(breaker)).log("已创建锁票发送熔断器");

    }

    /**
     * 通过本实例实际使用的 NameServer 读取唯一主节点的运行配置，拒绝未启用同步刷盘的试验环境。
     * @throws Exception 无法获取路由、节点数不符或实际刷盘模式不满足承诺
     */
    @org.springframework.context.event.EventListener(org.springframework.boot.context.event.ApplicationReadyEvent.class)
    void verifyStorage() throws Exception {
        if (!properties.enabled()) {
            return;
        }
        var api = client().getDefaultMQProducerImpl().getMqClientFactory().getMQClientAPIImpl();
        long timeout = properties.sendTimeout().toMillis();
        var brokers = api.getBrokerClusterInfo(timeout).getBrokerAddrTable();
        // 监听端口可能早于首次路由注册就绪，等待时不开放同步受理。
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(35);
        while (brokers.isEmpty() && System.nanoTime() < deadline) {
            Thread.sleep(500);
            brokers = api.getBrokerClusterInfo(timeout).getBrokerAddrTable();
        }
        if (brokers.size() != 1) {
            throw new IllegalStateException("同步受理要求唯一 Broker，实际节点数为 " + brokers.size());
        }
        var addresses = brokers.values().iterator().next().getBrokerAddrs();
        if (addresses.size() != 1 || addresses.get(0L) == null
                || !"SYNC_FLUSH".equals(api.getBrokerConfig(addresses.get(0L), timeout).getProperty("flushDiskType"))) {
            throw new IllegalStateException("购票受理要求单 Broker 实际开启 SYNC_FLUSH");
        }
        verified = true;
        LOGGER.info("购票受理已核实单 Broker flushDiskType=SYNC_FLUSH");
    }

    /**
     * 完整申请不进入本地首投队列，沿用两类消息共用的发送熔断预算。
     * @param message 预占原号
     * @param application 携带签名的完整申请
     * @return 只有 SEND_OK 可确认同步受理
     */
    @Override
    public SendResult sendApplication(OrderLockMessage message, String application) {
        return deliver(message, application, 0);
    }

    /**
     * 按持久记录恢复同一签名申请，共享发送熔断预算。
     * @param message 原申请号
     * @param application 原始签名内容
     * @param round 本次已领取的恢复轮次
     * @throws IllegalArgumentException 恢复轮次小于一
     * @return 本次发送结果
     */
    @Override
    public SendResult redrive(OrderLockMessage message, String application, int round) {
        if (round < 1) {
            throw new IllegalArgumentException("恢复轮次必须为正");
        }
        return deliver(message, application, round);
    }

    /**
     * 通过同一个熔断预算进行一次同步申请发送，离线或未核实持久化时禁止承诺。
     * @param message 原请求号
     * @param application 验签所需的完整原文
     * @param round 首次为零，实际死信恢复时使用已领取轮次
     * @return 发送是否确认
     */
    private SendResult deliver(OrderLockMessage message, String application, int round) {
        if (!verified || application == null || application.isBlank()) {
            return SendResult.NOT_SENT;
        }
        var allowed = acquire("LOCK_ORDER", message.purchaseRequestId().toString(), round == 0, application, round,
                null);
        if (allowed.isEmpty()) {
            return SendResult.BREAKER_REJECTED;
        }
        try (var permit = allowed.orElseThrow()) {
            return permit.send();
        }
    }

    /**
     * 使用稳定事件 ID 和同步存储确认投递一次已提交实收。
     * @param event 已提交的原事件
     * @param first 是否为提交后的首投
     * @return 本次已确认、未发送或确认未知
     */
    @Override
    public SendResult sendPaymentConfirmed(PaymentConfirmed event, boolean first) {
        if (!verified) {
            return SendResult.NOT_SENT;
        }
        var allowed = acquire(PaymentConfirmed.TAG, event.eventId(), first, null, 0, json.writeValueAsBytes(event));
        if (allowed.isEmpty()) {
            return SendResult.BREAKER_REJECTED;
        }
        try (var permit = allowed.get()) {
            return permit.send();
        }
    }

    /**
     * 取得发送许可，同时保留首投或补发的来源供评测读取。
     * @param kind 消息类型
     * @param id 业务号
     * @param application 锁票签名原文，支付事件为空
     * @param body 支付事件正文，锁票使用原申请号
     * @param firstAttempt 由首次受理安排的发送为真
     * @return 本地熔断允许时绑定该次发送的许可
     * @param round 首次为零，恢复时为本次已领取轮次
     */
    private Optional<SendPermit> acquire(String kind, String id, boolean firstAttempt, String application, int round,
            byte[] body) {
        if (!properties.enabled() || stopped) {
            return Optional.empty();
        }
        Optional<CircuitBreaker.Permit> permit = breaker.tryAcquire();
        metrics.recordBreakerState(Operation.MQ_SEND, breaker.state());
        if (experiment != null) {
            experiment.event(permit.isEmpty() ? "breaker_rejected" : "breaker_permit",
                    "dependency", "mq", "businessId", id, "phase",
                    permit.map(CircuitBreaker.Permit::phaseAtAcquisition).orElse(breaker.state()),
                    "kind", kind, "delivery", firstAttempt ? "first" : "retry");
        }
        if (permit.isEmpty()) {
            metrics.recordBreakerRejection(Operation.MQ_SEND);
            metrics.recordDependencyOperation("rocketmq", kind, "breaker_rejected");
            metrics.recordMessage(kind, firstAttempt ? "first" : "retry", "rejected");
            LOGGER.atDebug().addKeyValue("event", "lock_send_rejected")
                    .addKeyValue("business_id", id).addKeyValue("kind", kind).addKeyValue("first", firstAttempt)
                    .log("锁票发送未取得熔断许可");
        }
        return permit.map(value -> new BrokerPermit(kind, id, value, firstAttempt, application, round, body));
    }

    /**
     * 懒启动发送客户端，在依赖恢复时可再次启动。
     * @return 已启动的共享发送方
     * @throws MQClientException 本地发送客户端未能启动
     */
    private synchronized DefaultMQProducer client() throws MQClientException {
        if (stopped) {
            throw new MQClientException("发送客户端正在关闭", null);
        }
        if (producer == null) {
            var candidate = new DefaultMQProducer(properties.producerGroup());
            candidate.setNamesrvAddr(properties.nameserver());
            candidate.setVipChannelEnabled(false);
            candidate.setRetryTimesWhenSendFailed(0);
            candidate.setRetryAnotherBrokerWhenNotStoreOK(false);
            try {
                candidate.start();
                producer = candidate;
            } catch (MQClientException failure) {
                candidate.shutdown();
                throw failure;
            }
        }
        return producer;
    }

    /**
     * 投递一次原申请号。Broker 返回非成功状态或无法排除已接收时保留未知结果。
     * @param kind 消息类型
     * @param id 业务号
     * @param application 预占申请的签名属性，支付事件为空
     * @param body 支付事件正文，锁票使用申请号
     * @param firstAttempt 是否由首次受理安排发送
     * @return 依赖此次是否确认
     * @param round 首次为零，恢复时为本次已领取轮次
     */
    private SendResult sendOnce(String kind, String id, boolean firstAttempt, String application, int round,
            byte[] body) {
        DefaultMQProducer current;
        try {
            current = client();
        } catch (MQClientException failure) {
            LOGGER.atWarn().addKeyValue("business_id", id).addKeyValue("kind", kind).setCause(failure)
                    .log("锁票发送客户端未启动");
            return SendResult.NOT_SENT;
        }
        Message wire = new Message(properties.topic(), kind, body == null ? id.getBytes(StandardCharsets.UTF_8) : body);
        wire.setKeys(id);
        wire.setWaitStoreMsgOK(true);
        if (application != null) {
            wire.putUserProperty(PurchaseHandoff.APPLICATION, application);
            if (round > 0) {
                wire.putUserProperty("BT_RECOVERY_ROUND", Integer.toString(round));
            }
        }
        if (!evaluationGeneration.isEmpty()) {
            wire.putUserProperty("BT_GENERATION", evaluationGeneration);
            wire.putUserProperty("BT_DELIVERY", firstAttempt ? "first" : "retry");
        }
        try {
            return current.send(wire, properties.sendTimeout().toMillis()).getSendStatus() == SendStatus.SEND_OK
                    ? SendResult.CONFIRMED
                    : SendResult.CONFIRMATION_UNKNOWN;
        } catch (RemotingConnectException failure) {
            return SendResult.NOT_SENT;
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            return SendResult.CONFIRMATION_UNKNOWN;
        } catch (Exception failure) {
            LOGGER.atDebug().addKeyValue("purchase_request_id", id).setCause(failure).log("Broker 发送未获确认");
            return SendResult.CONFIRMATION_UNKNOWN;
        }
    }

    /** 关闭当前发送客户端，未发送的支付事件仍可由发件箱恢复。 */
    @PreDestroy
    synchronized void shutdown() {
        stopped = true;
        if (producer != null) {
            producer.shutdown();
        }
    }

    /** 将一条具体消息与熔断许可绑定。 */
    private final class BrokerPermit implements SendPermit {
        /** 本许可允许实际发送的消息。 */
        private final String id;
        /** 消息标签。 */
        private final String kind;
        /** 对应的依赖试探许可。 */
        private final CircuitBreaker.Permit permit;
        /** 这次许可是否由首次受理触发。 */
        private final boolean firstAttempt;
        /** 锁票首投与恢复均附加原始申请。 */
        private final String application;
        /** 首投为零，死信恢复携带已持久领取的轮次。 */
        private final int round;
        /** 支付事件正文，锁票使用申请号。 */
        private final byte[] body;
        /** 本许可已消费或归还时为真。 */
        private boolean finished;

        /**
         * 保存锁票时约定的消息和调用轮次。
         * @param kind 消息类型
         * @param id 业务号
         * @param permit 底层许可
         * @param firstAttempt 首投为真，补发为假
         * @param application 完整申请或空值
         * @param round 首次为零，恢复时为本次已领取轮次
         * @param body 支付事件正文
        */
        private BrokerPermit(String kind, String id, CircuitBreaker.Permit permit, boolean firstAttempt,
                String application, int round, byte[] body) {
            this.body = body;
            this.round = round;
            this.application = application;
            this.firstAttempt = firstAttempt;
            this.kind = kind;
            this.id = id;
            this.permit = permit;
        }

        /**
         * 凭当前许可发送一次，报告实际结果。
         * @return Broker 已确认、确定未发送或确认未知
         * @throws IllegalStateException 许可已使用或归还
         */
        @Override
        public synchronized SendResult send() {
            if (finished) {
                throw new IllegalStateException("锁票许可已结束");
            }
            finished = true;
            if (permit.revoked()) {
                permit.close();
                metrics.recordBreakerRejection(Operation.MQ_SEND);
                metrics.recordDependencyOperation("rocketmq", kind, "breaker_rejected");
                return SendResult.BREAKER_REJECTED;
            }
            long started = System.nanoTime();
            SendResult result = sendOnce(kind, id, firstAttempt, application, round, body);
            CallOutcome outcome = switch (result) {
                case CONFIRMED -> CallOutcome.RESPONDED;
                case NOT_SENT -> CallOutcome.CONNECTION_FAILED;
                case CONFIRMATION_UNKNOWN -> CallOutcome.CONFIRMATION_UNKNOWN;
                case BREAKER_REJECTED -> throw new IllegalStateException("发送已开始，不可再本地拒绝");
            };
            permit.complete(result == SendResult.CONFIRMED);
            metrics.recordMessage(kind, firstAttempt ? "first" : "retry", result.name());
            metrics.recordDependencyOperation("rocketmq", kind, result.name());
            metrics.recordCall(Operation.MQ_SEND, permit.phaseAtAcquisition(), outcome,
                    Duration.ofNanos(System.nanoTime() - started));
            metrics.recordBreakerState(Operation.MQ_SEND, breaker.state());
            LOGGER.atInfo().addKeyValue("event", "purchase_message_sent")
                    .addKeyValue("business_id", id).addKeyValue("kind", kind)
                    .addKeyValue("send_result", result).addKeyValue("phase", permit.phaseAtAcquisition())
                    .addKeyValue("first", firstAttempt).addKeyValue("started_ns", started)
                    .log("锁票消息发送结束");
            return result;
        }

        /** 归还未使用的底层许可，包括补发时间没有确认推进的情况。 */
        @Override
        public synchronized void close() {
            finished = true;
            permit.close();
        }
    }
}
