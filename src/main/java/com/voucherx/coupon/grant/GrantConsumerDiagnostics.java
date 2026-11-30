package com.voucherx.coupon.grant;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.apache.rocketmq.client.consumer.DefaultMQPushConsumer;
import org.apache.rocketmq.client.consumer.store.ReadOffsetType;
import org.apache.rocketmq.client.exception.MQBrokerException;
import org.apache.rocketmq.common.message.MessageQueue;
import org.apache.rocketmq.remoting.exception.RemotingException;
import org.apache.rocketmq.remoting.protocol.admin.OffsetWrapper;
import org.apache.rocketmq.remoting.protocol.body.ProcessQueueInfo;
import org.springframework.boot.actuate.endpoint.annotation.Endpoint;
import org.springframework.boot.actuate.endpoint.annotation.ReadOperation;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;

import io.micrometer.core.instrument.MeterRegistry;

/** 在评测管理端口汇总消费回调、发券许可、MQ 位点和池等待。 */
@Component
@Profile("test")
@Endpoint(id = "grantdiagnostics")
@ConditionalOnProperty(name = "voucherx.observation.grant-diagnostics", havingValue = "true")
final class GrantConsumerDiagnostics {
    /** 每次抓取 Broker 位点的 RPC 预算。 */
    private static final long BROKER_TIMEOUT_MS = 250;

    /** 读取两组池的现有 Micrometer 指标。 */
    private final MeterRegistry meters;
    /** 发券主题，用来排除 SDK 的重试主题。 */
    private final String topic;
    /** 当前实例每个队列的在用回调。 */
    private final Map<MessageQueue, Integer> callbacksByQueue = new HashMap<>();
    /** 订阅成功后供管理线程读取的客户端。 */
    private volatile DefaultMQPushConsumer client;
    /** SDK 消费回调并发上限。 */
    private int limit;
    /** 当前占用的 SDK 回调线程数。 */
    private int callbacks;
    /** 当前在发券方法内持有的业务许可数。 */
    private int permits;
    /** 已结束的满载区间总长。 */
    private long fullNanos;
    /** 当前一轮满载开始的单调时间。 */
    private long fullSince;
    /** 已进入 SDK 回调的次数，包含重复交付。 */
    private long entered;
    /** 已退出 SDK 回调的次数。 */
    private long exited;

    /**
     * 持有指标注册表，管理请求直接读取现有的两池计量。
     * @param meters 应用指标注册表
     * @param properties 发券订阅设置
     */
    GrantConsumerDiagnostics(MeterRegistry meters, GrantDeliveryProperties properties) {
        this.meters = meters;
        this.topic = properties.topic();
    }

    /**
     * 订阅启动后发布客户端，后续按实际并发上限累计满载时间。
     * @param startedClient 已启动的发券订阅客户端
     */
    synchronized void started(DefaultMQPushConsumer startedClient) {
        limit = startedClient.getConsumeThreadMax();
        if (callbacks == limit) {
            fullSince = System.nanoTime();
        }
        client = startedClient;
    }

    /**
     * 回调刚进入时记录队列占用，在达到配置上限时开始计时。
     * @param queue 本次回调对应的 SDK 队列
     */
    synchronized void callbackEntered(MessageQueue queue) {
        entered++;
        callbacksByQueue.merge(queue, 1, Integer::sum);
        if (++callbacks == limit) {
            fullSince = System.nanoTime();
        }
    }

    /**
     * 回调退出时归还队列占用，在离开满载区间时结算累计时间。
     * @param queue 本次回调对应的 SDK 队列
     */
    synchronized void callbackExited(MessageQueue queue) {
        exited++;
        callbacksByQueue.computeIfPresent(queue, (key, count) -> count == 1 ? null : count - 1);
        if (callbacks-- == limit) {
            fullNanos += System.nanoTime() - fullSince;
        }
    }

    /** 发券获得实际许可后增加在用数。 */
    synchronized void permitAcquired() {
        permits++;
    }

    /** 发券方法退出时减少在用数，Redis 结清仍计在回调占用内。 */
    synchronized void permitReleased() {
        permits--;
    }

    /**
     * 读取应用内队列、两池以及 Broker 的消费进度。各子查询携带各自的时间边界。
     * @param broker 是否读取 Broker 的位点，关闭时只读本地状态
     * @return 当前读数以及 Broker 查询错误
     */
    @ReadOperation
    public Map<String, Object> read(Boolean broker) {
        Map<String, Object> result = new LinkedHashMap<>();
        DefaultMQPushConsumer current = client;
        if (current == null) {
            return Map.of("ready", false);
        }
        var implementation = current.getDefaultMQPushConsumerImpl();
        var assigned = implementation.getRebalanceImpl().getProcessQueueTable();
        Activity activity = activity();
        result.put("ready", true);
        result.put("localAtMs", System.currentTimeMillis());
        result.put("activity", activity.totals());
        List<Map<String, Object>> queues = new ArrayList<>();
        assigned.forEach((key, queue) -> {
            if (key.getTopic().equals(topic) && !queue.isDropped()) {
                ProcessQueueInfo info = new ProcessQueueInfo();
                queue.fillProcessQueueInfo(info);
                long consumed = implementation.getOffsetStore().readOffset(key, ReadOffsetType.READ_FROM_MEMORY);
                int cached = info.getCachedMsgCount();
                queues.add(Map.of("broker", key.getBrokerName(), "queue", key.getQueueId(),
                        "cached", cached, "callbacks", activity.byQueue().getOrDefault(key, 0),
                        "pullLowerBound", cached > 0 ? info.getCachedMsgMaxOffset() + 1 : consumed,
                        "localConsumedOffset", consumed));
            }
        });
        result.put("queues", queues);
        result.put("pools", Map.of("ordinary", pool("voucherx-ordinary"), "redemption", pool("voucherx-redemption")));
        if (Boolean.TRUE.equals(broker)) {
            result.put("brokerStartedMs", System.currentTimeMillis());
            try {
                result.put("brokerQueues", brokerQueues(current, queues));
            } catch (MQBrokerException | RemotingException failure) {
                result.put("brokerError", failure.getClass().getSimpleName());
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                result.put("brokerError", "InterruptedException");
            }
            result.put("brokerObservedMs", System.currentTimeMillis());
        }
        return result;
    }

    /**
     * 复制回调计数并结算本次读数之前所有满载时间。
     * @return 本地占用次数及满载计时
     */
    private synchronized Activity activity() {
        long total = callbacks == limit ? fullNanos + System.nanoTime() - fullSince : fullNanos;
        return new Activity(Map.of("limit", (long) limit, "callbacks", (long) callbacks, "permits", (long) permits,
                "entered", entered, "exited", exited, "fullNanos", total), Map.copyOf(callbacksByQueue));
    }

    /**
     * 按当前分配的 Broker 请求一次主题消费统计，返回各队列的 Broker 位点。
     * @param current 活动的发券订阅
     * @param queues 客户端当前分配的发券队列
     * @return Broker 最新、拉取和已确认位点
     * @throws RemotingException Broker 通信超时或连接失败
     * @throws MQBrokerException Broker 拒绝返回消费统计
     * @throws InterruptedException 查询消费统计期间管理线程被中断
     */
    private List<Map<String, Object>> brokerQueues(DefaultMQPushConsumer current, List<Map<String, Object>> queues)
            throws RemotingException, MQBrokerException, InterruptedException {
        var factory = current.getDefaultMQPushConsumerImpl().getmQClientFactory();
        List<Map<String, Object>> rows = new ArrayList<>();
        for (String name : queues.stream().map(row -> (String) row.get("broker")).distinct().toList()) {
            String address = factory.findBrokerAddressInPublish(name);
            if (address == null) {
                continue;
            }
            var stats = factory.getMQClientAPIImpl().getConsumeStats(address, current.getConsumerGroup(),
                    topic, BROKER_TIMEOUT_MS);
            stats.getOffsetTable().forEach((queue, offset) -> rows.add(brokerQueue(queue, offset)));
        }
        return rows;
    }

    /**
     * 将一个 Broker 队列的位点展开成管理端口的读数。
     * @param queue 位点所属队列
     * @param offset Broker 的统计回执
     * @return 队列标识和位点
     */
    private static Map<String, Object> brokerQueue(MessageQueue queue, OffsetWrapper offset) {
        return Map.of("broker", queue.getBrokerName(), "queue", queue.getQueueId(), "maxOffset",
                offset.getBrokerOffset(),
                "brokerPullOffset", offset.getPullOffset(), "committedOffset", offset.getConsumerOffset());
    }

    /**
     * 读取指定池的占用、等待人数与借连接计时。未初始化的计量从响应中省略。
     * @param name Hikari 池名
     * @return 瞬时连接数及累计计时
     */
    private Map<String, Number> pool(String name) {
        Map<String, Number> values = new LinkedHashMap<>();
        for (String metric : List.of("active", "idle", "pending", "max")) {
            var gauge = meters.find("hikaricp.connections." + metric).tag("pool", name).gauge();
            if (gauge != null && Double.isFinite(gauge.value())) {
                values.put(metric, gauge.value());
            }
        }
        var timer = meters.find("hikaricp.connections.acquire").tag("pool", name).timer();
        if (timer != null) {
            values.put("acquireCount", timer.count());
            values.put("acquireNanos", timer.totalTime(java.util.concurrent.TimeUnit.NANOSECONDS));
        }
        var timeout = meters.find("hikaricp.connections.timeout").tag("pool", name).counter();
        if (timeout != null) {
            values.put("timeouts", timeout.count());
        }
        return values;
    }

    /**
     * 汇集一刻的整体占用和各队列回调占用。
     * @param totals 累计次数及当前占用
     * @param byQueue 各队列当前占用
     */
    private record Activity(Map<String, Long> totals, Map<MessageQueue, Integer> byQueue) {
    }
}
