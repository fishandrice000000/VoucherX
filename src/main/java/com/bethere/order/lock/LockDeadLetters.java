package com.bethere.order.lock;

import java.nio.charset.StandardCharsets;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import org.apache.rocketmq.client.consumer.DefaultMQPullConsumer;
import org.springframework.beans.factory.annotation.Qualifier;
import com.bethere.admission.CircuitBreaker;
import com.bethere.observation.PurchasePipelineMetrics;
import java.util.concurrent.Callable;
import org.apache.rocketmq.client.exception.MQClientException;
import org.apache.rocketmq.common.MixAll;
import org.apache.rocketmq.common.message.MessageExt;
import org.apache.rocketmq.remoting.protocol.ResponseCode;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import com.bethere.messaging.ConsumerSettings;
import com.bethere.purchase.PurchaseHandoff;
import com.bethere.purchase.PurchaseRequestMapper;
import jakarta.annotation.PreDestroy;

/** 单 Broker 的锁票组只读死信观察器。只有死信会建立恢复记录，正常消费不附加写操作。 */
@Component
@EnableConfigurationProperties(DeadLetterSettings.class)
@SuppressWarnings("deprecation")
public final class LockDeadLetters {
    /** 检测失败、隔离和额度告警。 */
    private static final Logger LOG = LoggerFactory.getLogger(LockDeadLetters.class);
    /** 实际锁票订阅对应的死信主题。 */
    private final String topic;
    /** 当前部署的投递配置。 */
    private final LockDeliveryProperties delivery;
    /** 单进程恢复预算。 */
    private final DeadLetterSettings settings;
    /** 原消息验签服务。 */
    private final PurchaseHandoff signatures;
    /** 异常记录和已持久化位点。 */
    private final JdbcClient db;
    /** 订单终态查询。 */
    private final PurchaseRequestMapper outcomes;
    /** 与正常受理共享熔断器的同步投递服务。 */
    private final OrderLockProducer producer;
    /** 发送和主动死信读取共用的熔断状态。 */
    private final CircuitBreaker breaker;
    /** 记录各主动 I/O 的实际结果与本地拒绝。 */
    private final PurchasePipelineMetrics metrics;
    /** 只使用显式物理位点，不提交业务消费组进度。 */
    private DefaultMQPullConsumer reader;
    /** 上次实际发送的单调时间，跨扫描轮次限速。 */
    private long lastSend;

    /**
     * 按实际订阅确定死信来源。
     * @param groups 共享或独立消费组
     * @param delivery 消息服务地址和组名
     * @param settings 恢复参数
     * @param signatures 消息签名器
     * @param db 普通池异常账本
     * @param outcomes 原号查询
     * @param producer 受理生产者
     * @param breaker 共享 RocketMQ 依赖许可
     * @param metrics 死信读取依赖指标
     */
    public LockDeadLetters(ConsumerSettings groups, LockDeliveryProperties delivery, DeadLetterSettings settings,
            PurchaseHandoff signatures, JdbcClient db, PurchaseRequestMapper outcomes, OrderLockProducer producer,
            @Qualifier("rocketMqBreaker") CircuitBreaker breaker, PurchasePipelineMetrics metrics) {
        topic = MixAll.getDLQTopic(groups.subscriptions(delivery).getFirst().group());
        this.delivery = delivery;
        this.settings = settings;
        this.signatures = signatures;
        this.db = db;
        this.outcomes = outcomes;
        this.producer = producer;
        this.breaker = breaker;
        this.metrics = metrics;
    }

    /** 逐位点登记死信。拉取失败仍处理已持久化的冷却记录。 */
    @Scheduled(fixedDelayString = "${bethere.purchase.dead-letter.scan-delay}", initialDelayString = "${bethere.purchase.dead-letter.scan-delay}")
    public synchronized void scan() {
        if (!delivery.enabled()) {
            return;
        }
        try {
            discover();
        } catch (ReadDeferred deferred) {
            // 仍可按已有死信记录查主库，不前移尚未读取的位点。
        } catch (MQClientException failure) {
            if (!missingTopic(failure)) {
                LOG.warn("未能读取锁票死信路由 {}", topic, failure);
            }
        } catch (InterruptedException stopped) {
            Thread.currentThread().interrupt();
            return;
        } catch (Exception failure) {
            LOG.warn("死信扫描中断，保留已登记进度 {}", topic, failure);
        }
        processDue();
    }

    /** 按持续保存的轮次查回终态或重投。只复核已出现订单的旧记录，避免长时间在途项挤占恢复名额。 */
    void processDue() {
        var completed = db.sql("""
                SELECT d.queue_offset,BIN_TO_UUID(d.request_id),d.application,d.source_round
                FROM lock_dead_letter d JOIN ticket_order o ON o.purchase_request_id=d.request_id
                WHERE d.dlq=? AND d.state IN ('SENT','UNKNOWN','CLAIMED')
                ORDER BY d.queue_offset LIMIT ?
                """).param(topic).param(settings.batchSize()).query((rs, i) -> new Item(rs.getLong(1),
                UUID.fromString(rs.getString(2)), rs.getString(3), rs.getInt(4))).list();
        for (var item : completed) {
            reconcile(item);
        }
        var due = db.sql("""
                SELECT queue_offset,BIN_TO_UUID(request_id),application,source_round FROM lock_dead_letter
                WHERE dlq=? AND state='WAITING' AND due_at<=UTC_TIMESTAMP(6) ORDER BY due_at,queue_offset LIMIT ?
                """).param(topic).param(settings.batchSize()).query((rs, i) -> new Item(rs.getLong(1),
                UUID.fromString(rs.getString(2)), rs.getString(3), rs.getInt(4))).list();
        for (var item : due) {
            try {
                recover(item);
            } catch (InterruptedException stopped) {
                Thread.currentThread().interrupt();
                return;
            } catch (RuntimeException failure) {
                LOG.error("锁票死信待核实 {}", item.id(), failure);
            }
        }
    }

    /**
     * 从上次成功落库的下一位读取同一队列。历史已被清理时告警并保留缺口。
     * @throws Exception 客户端启动、路由、拉取或持久化失败
     */
    private void discover() throws Exception {
        if (reader == null) {
            if (breaker.rejecting()) {
                metrics.recordDependencyOperation("rocketmq", "dlq_route", "breaker_rejected");
                throw new ReadDeferred();
            }
            var candidate = new DefaultMQPullConsumer("bt-dlq-observer-" + UUID.randomUUID());
            candidate.setNamesrvAddr(delivery.nameserver());
            candidate.setInstanceName(candidate.getConsumerGroup());
            candidate.setVipChannelEnabled(false);
            try {
                // 启动 SDK 客户端只准备通信，路由请求才产生第一条业务样本。
                candidate.start();
                reader = candidate;
            } catch (Exception failure) {
                candidate.shutdown();
                throw failure;
            }
        }
        var queues = read("dlq_route", () -> reader.fetchSubscribeMessageQueues(topic));
        if (queues.size() != 1) {
            throw new IllegalStateException("要求单 Broker 单死信队列");
        }
        var queue = queues.iterator().next();
        long next = db.sql("SELECT COALESCE(MAX(queue_offset)+1,0) FROM lock_dead_letter WHERE dlq=?")
                .param(topic).query(Long.class).single();
        long min = read("dlq_min_offset", () -> reader.minOffset(queue));
        if (next < min || next > read("dlq_max_offset", () -> reader.maxOffset(queue))) {
            LOG.error("锁票死信位点不连续，需人工核账 主题={} 下一位={} 最早={}", topic, next, min);
            return;
        }
        long start = next;
        var result = read("dlq_pull", () -> reader.pull(queue, "*", start, settings.batchSize()));
        if (result.getMsgFoundList() != null) {
            for (var message : result.getMsgFoundList()) {
                if (message.getQueueOffset() != next++) {
                    throw new IllegalStateException("死信队列出现位点缺口");
                }
                register(message);
            }
        }
    }

    /** 未访问 Broker 时停止本轮读取，保留已落库的连续位点。 */
    private static final class ReadDeferred extends Exception {
    }

    /**
     * 只采样这一条主动 Broker 请求。读成功可以继续发现待发义务，但不能证明同步刷盘链路已经恢复。
     * @param <T> SDK 回执类型
     * @param operation 固定指标标签
     * @param call 本次路由、位点或拉取调用
     * @return Broker 读回结果
     * @throws Exception 熔断延期、读取中断或 Broker 请求失败
     */
    private <T> T read(String operation, Callable<T> call) throws Exception {
        var acquired = breaker.tryAcquire(false);
        metrics.recordBreakerState(com.bethere.observation.TicketMetrics.Operation.MQ_SEND, breaker.state());
        if (acquired.isEmpty()) {
            metrics.recordDependencyOperation("rocketmq", operation, "breaker_rejected");
            throw new ReadDeferred();
        }
        try (var permit = acquired.orElseThrow()) {
            if (permit.revoked()) {
                metrics.recordDependencyOperation("rocketmq", operation, "breaker_rejected");
                throw new ReadDeferred();
            }
            try {
                T result = call.call();
                permit.complete(true);
                metrics.recordDependencyOperation("rocketmq", operation, "responded");
                return result;
            } catch (InterruptedException stopped) {
                throw stopped;
            } catch (Exception failure) {
                boolean topicAbsent = missingTopic(failure);
                permit.complete(topicAbsent);
                metrics.recordDependencyOperation("rocketmq", operation, topicAbsent ? "responded" : "failed");
                throw failure;
            } finally {
                metrics.recordBreakerState(com.bethere.observation.TicketMetrics.Operation.MQ_SEND, breaker.state());
            }
        }
    }

    /**
     * 判断 NameServer 是否正常回复当前没有死信主题。管理客户端会再包装一层异常。
     * @param failure SDK 调用抛出的异常或其包装
     * @return 原响应码表示主题不存在时为真
     */
    private boolean missingTopic(Throwable failure) {
        for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
            if (cause instanceof MQClientException clientFailure
                    && clientFailure.getResponseCode() == ResponseCode.TOPIC_NOT_EXIST) {
                return true;
            }
        }
        return false;
    }

    /**
     * 先验证签名和原号。共享组其他标签只保留位点，损坏消息隔离以供人工核实。
     * @param message 实际死信
     */
    void register(MessageExt message) {
        String state = "OTHER";
        String application = null;
        String id = null;
        int round = 0;
        if ("LOCK_ORDER".equals(message.getTags())) {
            try {
                String raw = new String(message.getBody(), StandardCharsets.UTF_8);
                String signed = message.getUserProperty(PurchaseHandoff.APPLICATION);
                UUID key = UUID.fromString(raw);
                signatures.decode(key, signed);
                String value = message.getUserProperty("BT_RECOVERY_ROUND");
                round = value == null ? 0 : Integer.parseInt(value);
                if (round < 0 || !key.toString().equals(raw)) {
                    throw new IllegalArgumentException("锁票死信轮次或原号无效");
                }
                id = raw;
                application = signed;
                state = "WAITING";
            } catch (RuntimeException malformed) {
                state = "MANUAL";
                LOG.error("损坏的死信须按位点人工核实 {}", message.getQueueOffset(), malformed);
            }
        }
        db.sql("""
                INSERT INTO lock_dead_letter(dlq,queue_offset,message_id,request_id,application,source_round,state,due_at)
                VALUES (?,?,?,UUID_TO_BIN(?),?,?,?,TIMESTAMPADD(MICROSECOND,?,UTC_TIMESTAMP(6)))
                """)
                .param(topic).param(message.getQueueOffset()).param(message.getMsgId()).param(id)
                .param(application).param(round).param(state)
                .param(settings.cooldown().toNanos() / 1000).update();
    }

    /**
     * 校验终态和前一轮。领取后中断的记录留给人工，禁止凭超时再发一轮。
     * @param item 冷却已结束的死信
     * @throws InterruptedException 等待发送预算时收到停机信号
     */
    private void recover(Item item) throws InterruptedException {
        if (reconcile(item)) {
            return;
        }
        if (item.round() >= settings.maxRounds() || (item.round() > 0 &&
                db.sql("SELECT COUNT(*) FROM lock_dead_letter WHERE request_id=UUID_TO_BIN(?) AND claimed_round=? AND application=?")
                        .param(item.id().toString()).param(item.round()).param(item.application()).query(Long.class)
                        .single() != 1)) {
            finish(item, "MANUAL");
            return;
        }
        long spacing = (999_999_999L + settings.ratePerSecond()) / settings.ratePerSecond();
        long remaining = spacing - (System.nanoTime() - lastSend);
        if (remaining > 0) {
            TimeUnit.NANOSECONDS.sleep(remaining);
        }
        if (breaker.rejecting()) {
            metrics.recordDependencyOperation("rocketmq", "LOCK_ORDER", "breaker_rejected");
            return;
        }
        int round = item.round() + 1;
        try {
            if (db.sql(
                    "UPDATE lock_dead_letter SET claimed_round=?,state='CLAIMED' WHERE dlq=? AND queue_offset=? AND state='WAITING'")
                    .param(round).param(topic).param(item.offset()).update() != 1) {
                return;
            }
        } catch (DuplicateKeyException duplicate) {
            finish(item, "DUPLICATE");
            return;
        }
        var sent = producer.redrive(new OrderLockMessage(item.id()), item.application(), round);
        if (sent == OrderLockProducer.SendResult.BREAKER_REJECTED) {
            db.sql("""
                    UPDATE lock_dead_letter SET state='WAITING',claimed_round=NULL
                    WHERE dlq=? AND queue_offset=? AND state='CLAIMED' AND claimed_round=?
                    """).params(topic, item.offset(), round).update();
            return;
        }
        lastSend = System.nanoTime();
        finish(item, switch (sent) {
            case CONFIRMED -> "SENT";
            case NOT_SENT -> "MANUAL";
            case CONFIRMATION_UNKNOWN -> "UNKNOWN";
            case BREAKER_REJECTED -> throw new IllegalStateException("已延期死信不可标记发送结果");
        });
    }

    /**
     * 比对已签名消息中的原始资格，不能用不同归属的终态结清。
     * @param item 正在复核的死信
     * @return 原号已有裁决时为真，归属冲突留给人工
     */
    private boolean reconcile(Item item) {
        var original = signatures.decode(item.id(), item.application());
        var outcome = outcomes.findById(item.id());
        if (outcome.isEmpty()) {
            return false;
        }
        var known = outcome.orElseThrow();
        finish(item, known.reservation().equals(original.hold()) && original.arrived().equals(known.arrivedAt())
                ? "RESOLVED"
                : "MANUAL");
        return true;
    }

    /**
     * 记录已知结果，未能确认为已发的原号保留原始证据。
     * @param item 原位点
     * @param state 本次结束状态
     */
    private void finish(Item item, String state) {
        db.sql("UPDATE lock_dead_letter SET state=? WHERE dlq=? AND queue_offset=? AND state IN ('CLAIMED','WAITING','SENT','UNKNOWN')")
                .param(state).param(topic).param(item.offset()).update();
        if ("MANUAL".equals(state) || "UNKNOWN".equals(state)) {
            LOG.error("锁票死信须人工核实 原号={} 位点={} 状态={}", item.id(), item.offset(), state);
        }
    }

    /** 停机时释放只读客户端。 */
    @PreDestroy
    synchronized void close() {
        if (reader != null) {
            reader.shutdown();
            reader = null;
        }
    }

    /**
     * 单个已冷却原号。
     * @param offset 物理队列位点
     * @param id 申请号
     * @param application 原始签名内容
     * @param round 产生这次死信的发送轮次
     */
    private record Item(long offset, UUID id, String application, int round) {
    }
}
