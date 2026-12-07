package com.voucherx.coupon.grant;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Optional;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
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

import com.voucherx.admission.CircuitBreaker;
import com.voucherx.admission.DependencyCircuitBreaker;
import com.voucherx.observation.ClaimPipelineMetrics;
import com.voucherx.observation.VoucherMetrics.CallOutcome;
import com.voucherx.observation.VoucherMetrics.Operation;

import jakarta.annotation.PreDestroy;

/** 使用同一熔断器处理首次发送和到期补发，每次许可最多调用一次 Broker 发送。 */
@Component
final class RocketMqGrantProducer implements CouponGrantProducer {
    /** 首投拒绝、发送答复及原号的诊断日志。 */
    private static final Logger LOGGER = LoggerFactory.getLogger(RocketMqGrantProducer.class);
    /** Broker 路由及等待限额。 */
    private final GrantDeliveryProperties properties;
    /** 首投工作线程使用的有界队列。 */
    private final ThreadPoolExecutor first;
    /** 首投与补发共用的发送熔断器。 */
    private final CircuitBreaker breaker;
    /** 记录实际调用及本地拒绝。 */
    private final ClaimPipelineMetrics metrics;
    /** 中断评测给当前 JVM 分配的代次；空值时沿用正常消息属性。 */
    private final String evaluationGeneration;
    /** 已成功启动的发送客户端。 */
    private volatile DefaultMQProducer producer;
    /** 客户端是否进入关闭阶段。 */
    private volatile boolean stopped;

    /**
     * 准备非阻塞首投入口和独立发送熔断器。
     * @param properties 发券发送配置
     * @param metrics 依赖指标
     * @param evaluationGeneration 评测启动器传入的进程代次，默认空字符串
     */
    RocketMqGrantProducer(GrantDeliveryProperties properties, ClaimPipelineMetrics metrics,
            @Value("${voucherx.eval.delivery-generation:}") String evaluationGeneration) {
        this.evaluationGeneration = evaluationGeneration;
        this.properties = properties;
        this.metrics = metrics;
        this.breaker = new DependencyCircuitBreaker(properties.breakerWindow(), properties.breakerCooldown(),
                properties.breakerMinimum(), properties.breakerFailurePercent(), properties.breakerProbes());
        LOGGER.atDebug().addKeyValue("event", "grant_breaker_created")
                .addKeyValue("breaker_id", System.identityHashCode(breaker)).log("已创建发券发送熔断器");
        this.first = new ThreadPoolExecutor(properties.firstThreads(), properties.firstThreads(), 0, TimeUnit.SECONDS,
                new ArrayBlockingQueue<>(properties.firstQueueCapacity()),
                Thread.ofPlatform().name("voucherx-first-grant-", 0).factory());
    }

    /**
     * 从已提交的受理事务交接首投。队列拒绝后同号仍可由主库找回。
     * @param message 已确认首次受理的原号
     * @return 本地首投任务已入队时为真
     */
    @Override
    public boolean enqueueFirst(CouponGrantMessage message) {
        if (!properties.enabled()) {
            return false;
        }
        try {
            first.execute(() -> acquire(message, true).ifPresent(permit -> {
                try (permit) {
                    permit.send();
                }
            }));
            return true;
        } catch (RejectedExecutionException failure) {
            LOGGER.atWarn().addKeyValue("event", "grant_first_queue_full")
                    .addKeyValue("claim_request_id", message.claimRequestId()).log("首投队列不可用，等待到期补发");
            return false;
        }
    }

    /**
     * 为指定消息取得首投和补发共用的许可，拒绝时不发消息。
     * @param message 要发送的原号
     * @return 绑定当前轮次及原号的一次性许可
     */
    @Override
    public Optional<SendPermit> tryAcquireSend(CouponGrantMessage message) {
        return acquire(message, false);
    }

    /**
     * 取得发送许可，同时保留首投或补发的来源供评测读取。
     * @param message 要发送的申请号
     * @param firstAttempt 由首次受理安排的发送为真
     * @return 本地熔断允许时绑定该次发送的许可
     */
    private Optional<SendPermit> acquire(CouponGrantMessage message, boolean firstAttempt) {
        if (!properties.enabled() || stopped) {
            return Optional.empty();
        }
        Optional<CircuitBreaker.Permit> permit = breaker.tryAcquire();
        metrics.recordBreakerState(Operation.GRANT_MESSAGE_SEND, breaker.state());
        if (permit.isEmpty()) {
            metrics.recordBreakerRejection(Operation.GRANT_MESSAGE_SEND);
            LOGGER.atDebug().addKeyValue("event", "grant_send_rejected")
                    .addKeyValue("claim_request_id", message.claimRequestId()).addKeyValue("first", firstAttempt)
                    .log("发券发送未取得熔断许可");
        }
        return permit.map(value -> new BrokerPermit(message, value, firstAttempt));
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
     * @param message 原号消息
     * @param firstAttempt 是否由首次受理安排发送
     * @return 依赖此次是否确认
     */
    private SendResult sendOnce(CouponGrantMessage message, boolean firstAttempt) {
        DefaultMQProducer current;
        try {
            current = client();
        } catch (MQClientException failure) {
            LOGGER.atWarn().addKeyValue("claim_request_id", message.claimRequestId()).setCause(failure)
                    .log("发券发送客户端未启动");
            return SendResult.NOT_SENT;
        }
        String id = message.claimRequestId().toString();
        Message wire = new Message(properties.topic(), id.getBytes(StandardCharsets.UTF_8));
        wire.setKeys(id);
        if (!evaluationGeneration.isEmpty()) {
            wire.putUserProperty("VX_GENERATION", evaluationGeneration);
            wire.putUserProperty("VX_DELIVERY", firstAttempt ? "first" : "retry");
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
            LOGGER.atDebug().addKeyValue("claim_request_id", id).setCause(failure).log("Broker 发送未获确认");
            return SendResult.CONFIRMATION_UNKNOWN;
        }
    }

    /** 关闭队列和当前发送客户端，未送出的任务保留原主库申请。 */
    @PreDestroy
    synchronized void shutdown() {
        stopped = true;
        first.shutdownNow();
        if (producer != null) {
            producer.shutdown();
        }
    }

    /** 将一条具体消息与熔断许可绑定。 */
    private final class BrokerPermit implements SendPermit {
        /** 本许可允许实际发送的消息。 */
        private final CouponGrantMessage message;
        /** 对应的依赖试探许可。 */
        private final CircuitBreaker.Permit permit;
        /** 这次许可是否由首次受理触发。 */
        private final boolean firstAttempt;
        /** 本许可已消费或归还时为真。 */
        private boolean finished;

        /**
         * 保存发放时约定的消息和调用轮次。
         * @param message 唯一允许发送的消息
         * @param permit 底层许可
         * @param firstAttempt 首投为真，补发为假
         */
        private BrokerPermit(CouponGrantMessage message, CircuitBreaker.Permit permit, boolean firstAttempt) {
            this.firstAttempt = firstAttempt;
            this.message = message;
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
                throw new IllegalStateException("发券许可已结束");
            }
            finished = true;
            long started = System.nanoTime();
            SendResult result = sendOnce(message, firstAttempt);
            CallOutcome outcome = switch (result) {
                case CONFIRMED -> CallOutcome.RESPONDED;
                case NOT_SENT -> CallOutcome.CONNECTION_FAILED;
                case CONFIRMATION_UNKNOWN -> CallOutcome.CONFIRMATION_UNKNOWN;
            };
            permit.complete(result == SendResult.CONFIRMED);
            metrics.recordCall(Operation.GRANT_MESSAGE_SEND, permit.phaseAtAcquisition(), outcome,
                    Duration.ofNanos(System.nanoTime() - started));
            metrics.recordBreakerState(Operation.GRANT_MESSAGE_SEND, breaker.state());
            LOGGER.atInfo().addKeyValue("event", "claim_message_sent")
                    .addKeyValue("claim_request_id", message.claimRequestId())
                    .addKeyValue("send_result", result).addKeyValue("phase", permit.phaseAtAcquisition())
                    .addKeyValue("first", firstAttempt).addKeyValue("started_ns", started)
                    .log("发券消息发送结束");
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
