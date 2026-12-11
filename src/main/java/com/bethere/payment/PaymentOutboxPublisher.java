package com.bethere.payment;

import java.util.ArrayList;
import java.util.Locale;
import java.util.Set;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import com.bethere.eval.ExperimentProbe;
import com.bethere.messaging.BusinessMessages;
import com.bethere.messaging.ConsumerDataSource;
import com.bethere.order.lock.LockDeliveryProperties;
import com.bethere.order.lock.OrderLockProducer.SendResult;
import io.micrometer.core.instrument.MeterRegistry;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.event.TransactionalEventListener;

/** 将已提交事件立即交给后台发布，只有 Broker 确认才会进入合批写回。 */
@Component
public class PaymentOutboxPublisher {
    /** 发布失败时保留待办及诊断。 */
    private static final Logger LOG = LoggerFactory.getLogger(PaymentOutboxPublisher.class);
    /** 平台发件箱。 */
    private final PaymentOutbox outbox;
    /** 共享 Broker 发送保护。 */
    private final BusinessMessages messages;
    /** 并发与合批限制。 */
    private final PaymentOutboxSettings settings;
    /** 发布结果、排队及批量观测。 */
    private final MeterRegistry meters;
    /** 首投可在首次扫描前使用的最长排队预算。 */
    private final long firstQueueNanos;
    /** 首投与重发共用的有界网络执行器。 */
    private final ThreadPoolExecutor senders;
    /** 保护本实例内同一条待发事件排队或正在发送。 */
    private final Set<String> inFlight = ConcurrentHashMap.newKeySet();
    /** 存放已取得 Broker 确认但尚未标记的事件。 */
    private final BlockingQueue<Ack> acknowledgements;
    /** 批量写回只有一个工作线程。 */
    private Thread writer;
    /** 试验部署的故障注入与逐条时间戳。 */
    @Autowired(required = false)
    private ExperimentProbe experiment;

    /**
     * 配置网络与写回执行器。
     * @param outbox 平台发件箱
     * @param messages 实际 Broker 发送入口
     * @param settings 发件箱有效预算
     * @param mq Broker 一次发送期限
     * @param meters 发布与恢复计量
     */
    public PaymentOutboxPublisher(PaymentOutbox outbox, BusinessMessages messages, PaymentOutboxSettings settings,
            LockDeliveryProperties mq, MeterRegistry meters) {
        if (settings.firstCheckDelay().compareTo(mq.sendTimeout()) <= 0
                || settings.retryInterval().compareTo(mq.sendTimeout()) <= 0) {
            throw new IllegalArgumentException("发件箱首检和重试间隔须超过单次 MQ 发送时限");
        }
        this.outbox = outbox;
        this.messages = messages;
        this.settings = settings;
        this.meters = meters;
        this.firstQueueNanos = settings.firstCheckDelay().minus(mq.sendTimeout()).toNanos();
        this.senders = new ThreadPoolExecutor(settings.sendThreads(), settings.sendThreads(), 0, TimeUnit.SECONDS,
                new ArrayBlockingQueue<>(settings.sendQueueCapacity()),
                Thread.ofPlatform().name("bethere-payment-publish-", 0).factory());
        this.acknowledgements = new ArrayBlockingQueue<>(settings.ackQueueCapacity());
        meters.gauge("bethere.payment.outbox.active", senders, ThreadPoolExecutor::getActiveCount);
        meters.gauge("bethere.payment.outbox.send.queue", senders.getQueue(), java.util.Collection::size);
        meters.gauge("bethere.payment.outbox.ack.queue", acknowledgements, java.util.Collection::size);
    }

    /** 启动唯一的状态写回线程。 */
    @PostConstruct
    void start() {
        writer = Thread.ofPlatform().name("bethere-payment-published").start(this::write);
    }

    /**
     * 提交完成后记录首次收款，并立即把原事件交给有界后台首投。
     * @param registered 已提交的原资金事实和确认来源
     */
    @TransactionalEventListener
    void committed(PaymentOutbox.Registered registered) {
        var event = registered.event();
        String source = registered.source().toLowerCase(Locale.ROOT);
        meters.counter("bethere.payment.confirmed", "source", source).increment();
        if (experiment != null) {
            experiment.event("payment_confirmed", "orderId", event.orderId(), "source", source,
                    "noticeId", registered.noticeId(), "eventId", event.eventId());
        }
        enqueue(event, true);
    }

    /** 从付款池取已到期事件，重发工作在线程中分别认领。 */
    @Scheduled(fixedDelayString = "${bethere.payment.outbox.scan-delay:500ms}")
    public void scan() {
        ConsumerDataSource.paymentRecovery(() -> outbox.due(settings.batchSize())
                .forEach(event -> enqueue(event, false)));
    }

    /**
     * 事件最多在本实例队列占一个位置，队满时留待持久扫描。
     * @param event 不可变的原事件
     * @param first 已提交后直接触发时为真
     */
    private void enqueue(PaymentConfirmed event, boolean first) {
        String id = event.eventId();
        if (!inFlight.add(id)) {
            return;
        }
        long startBy = System.nanoTime() + firstQueueNanos;
        try {
            senders.execute(() -> publish(event, first, startBy));
        } catch (RejectedExecutionException failure) {
            inFlight.remove(id);
            meters.counter("bethere.payment.outbox.send", "outcome", "queue_full").increment();
        }
    }

    /**
     * 不占用 DB 连接发送。状态写回失败时仍按同一个事件恢复。
     * @param event 已提交的事件
     * @param first 是首投时为真
     * @param startBy 首投允许开始的本机单调时钟上界
     */
    private void publish(PaymentConfirmed event, boolean first, long startBy) {
        String id = event.eventId();
        try {
            if (first) {
                if (System.nanoTime() >= startBy || (experiment != null
                        && ConsumerDataSource.deliver(ConsumerDataSource.PAYMENT,
                                () -> experiment.skipFirst(PaymentConfirmed.TAG, id)))) {
                    meters.counter("bethere.payment.outbox.send", "outcome", "first_skipped").increment();
                    return;
                }
            } else if (!ConsumerDataSource.deliver(ConsumerDataSource.PAYMENT, () -> outbox.claim(id))) {
                return;
            }
            if (experiment != null) {
                experiment.event(first ? "first_queued" : "retry_scheduled", "kind", PaymentConfirmed.TAG,
                        "businessId", id, "orderId", event.orderId());
            }
            var result = messages.sendPaymentConfirmed(event, first);
            String outcome = result.name().toLowerCase(Locale.ROOT);
            meters.counter("bethere.payment.outbox.send", "outcome", outcome, "path", first ? "first" : "retry")
                    .increment();
            if (result == SendResult.BREAKER_REJECTED) {
                // 本机尚未发送。保留原事件，按扫描间隔继续尝试。
                return;
            }
            if (result != SendResult.CONFIRMED) {
                ConsumerDataSource.paymentRecovery(() -> outbox.failed(id, outcome));
            } else if (first && experiment != null && ConsumerDataSource.deliver(ConsumerDataSource.PAYMENT,
                    () -> experiment.dropOutboxAck(event.orderId(), id))) {
                meters.counter("bethere.payment.outbox.write", "outcome", "injected_lost_ack").increment();
            } else if (!acknowledgements.offer(new Ack(id, System.nanoTime()))) {
                meters.counter("bethere.payment.outbox.write", "outcome", "queue_full").increment();
            }
        } catch (RuntimeException failure) {
            LOG.warn("支付事件发布工作失败，等待扫描 eventId={}", id, failure);
        } finally {
            inFlight.remove(id);
        }
    }

    /** 从第一条确认的到达时刻计算等候上限，然后短事务合批写回。 */
    private void write() {
        try {
            while (!Thread.currentThread().isInterrupted()) {
                var first = acknowledgements.take();
                var batch = new ArrayList<String>(settings.ackBatchSize());
                batch.add(first.eventId());
                long deadline = first.observedAt() + settings.ackMaxWait().toNanos();
                while (batch.size() < settings.ackBatchSize()) {
                    var next = acknowledgements.poll(Math.max(0, deadline - System.nanoTime()), TimeUnit.NANOSECONDS);
                    if (next == null) {
                        break;
                    }
                    batch.add(next.eventId());
                }
                try {
                    int changed = ConsumerDataSource.deliver(ConsumerDataSource.PAYMENT,
                            () -> outbox.markPublished(batch));
                    meters.summary("bethere.payment.outbox.ack.batch").record(batch.size());
                    long elapsed = System.nanoTime() - first.observedAt();
                    meters.timer("bethere.payment.outbox.ack.age").record(elapsed, TimeUnit.NANOSECONDS);
                    meters.counter("bethere.payment.outbox.write", "outcome", "committed").increment();
                    if (experiment != null) {
                        experiment.event("outbox_published", "count", changed, "batchSize", batch.size(),
                                "oldestNanos", elapsed);
                    }
                } catch (RuntimeException failure) {
                    meters.counter("bethere.payment.outbox.write", "outcome", "failed").increment();
                    LOG.warn("支付事件合批写回失败，等待发件箱扫描 size={}", batch.size(), failure);
                }
            }
        } catch (InterruptedException stopped) {
            Thread.currentThread().interrupt();
        }
    }

    /** 关闭本地工作线程。未提交写回的事件由下一实例按期扫描。 */
    @PreDestroy
    void stop() {
        senders.shutdownNow();
        writer.interrupt();
    }

    /**
     * 已实际收到 Broker 持久确认的本地记录。
     * @param eventId 原事件 ID
     * @param observedAt 收到确认的本机单调时间
     */
    private record Ack(String eventId, long observedAt) {
    }
}
