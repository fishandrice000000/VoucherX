package com.bethere.order.lock;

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

/** 记录一个 RocketMQ 消费组独占的回调队列、在用线程和消费位点。 */
final class ConsumerGroupDiagnostics {
    /** 每次抓取 Broker 位点的 RPC 预算。 */
    private static final long BROKER_TIMEOUT_MS = 250;

    /** 锁票主题，用来排除 SDK 的重试主题。 */
    private final String topic;
    /** 当前实例每个队列的在用回调。 */
    private final Map<MessageQueue, Integer> callbacksByQueue = new HashMap<>();
    /** 订阅成功后供管理线程读取的客户端。 */
    private volatile DefaultMQPushConsumer client;
    /** SDK 消费回调并发上限。 */
    private final int limit;
    /** 当前占用的 SDK 回调线程数。 */
    private int callbacks;
    /** 已累积的回调占用线程纳秒数，按每次并发变化积分。 */
    private long occupiedNanos;
    /** 上次回调数发生变化的单调时间。 */
    private long changedAt = System.nanoTime();
    /** 已结束的满载区间总长。 */
    private long fullNanos;
    /** 当前一轮满载开始的单调时间。 */
    private long fullSince;
    /** 已进入 SDK 回调的次数，包含重复交付。 */
    private long entered;
    /** 已退出 SDK 回调的次数。 */
    private long exited;

    /**
     * 在启动前分配组内计数，首次拉取即计入回调。
     * @param topic 业务主题
     * @param limit 组内回调线程上限
     */
    ConsumerGroupDiagnostics(String topic, int limit) {
        this.topic = topic;
        this.limit = limit;
    }

    /**
     * 保存本组实际启动的客户端，供抓取队列和 Broker 位点。
     * @param startedClient 成功启动的客户端
     */
    void started(DefaultMQPushConsumer startedClient) {
        client = startedClient;
    }

    /**
     * 回调刚进入时记录队列占用，在达到配置上限时开始计时。
     * @param queue 本次回调对应的 SDK 队列
     */
    synchronized void callbackEntered(MessageQueue queue) {
        updateOccupancy();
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
        updateOccupancy();
        exited++;
        callbacksByQueue.computeIfPresent(queue, (key, count) -> count == 1 ? null : count - 1);
        if (callbacks-- == limit) {
            fullNanos += System.nanoTime() - fullSince;
        }
    }

    /** 在组锁内按此前的在用数结算上一段占用。 */
    private void updateOccupancy() {
        long now = System.nanoTime();
        occupiedNanos += (now - changedAt) * callbacks;
        changedAt = now;
    }

    /**
     * 读取本组客户端回调、队列缓存以及 Broker 的消费进度。各子查询携带各自的时间边界。
     * @param broker 是否读取 Broker 的位点，关闭时只读本地状态
     * @return 当前读数以及 Broker 查询错误
     */
    public Map<String, Object> read(Boolean broker) {
        Map<String, Object> result = new LinkedHashMap<>();
        DefaultMQPushConsumer current = client;
        if (current == null) {
            return Map.of("ready", false);
        }
        var implementation = current.getDefaultMQPushConsumerImpl();
        var assigned = implementation.getRebalanceImpl().getProcessQueueTable();
        Session session = session();
        result.put("ready", true);
        result.put("localAtMs", System.currentTimeMillis());
        result.put("session", session.totals());
        List<Map<String, Object>> queues = new ArrayList<>();
        assigned.forEach((key, queue) -> {
            if (key.getTopic().equals(topic) && !queue.isDropped()) {
                ProcessQueueInfo info = new ProcessQueueInfo();
                queue.fillProcessQueueInfo(info);
                long consumed = implementation.getOffsetStore().readOffset(key, ReadOffsetType.READ_FROM_MEMORY);
                int cached = info.getCachedMsgCount();
                queues.add(Map.of("broker", key.getBrokerName(), "queue", key.getQueueId(),
                        "cached", cached, "callbacks", session.byQueue().getOrDefault(key, 0),
                        "pullLowerBound", cached > 0 ? info.getCachedMsgMaxOffset() + 1 : consumed,
                        "localConsumedOffset", consumed));
            }
        });
        result.put("queues", queues);
        result.put("tag", implementation.getRebalanceImpl().getSubscriptionInner().get(topic).getSubString());
        result.put("threadsMin", current.getConsumeThreadMin());
        result.put("threadsMax", current.getConsumeThreadMax());
        result.put("group", current.getConsumerGroup());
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
    private synchronized Session session() {
        updateOccupancy();
        long total = callbacks == limit ? fullNanos + System.nanoTime() - fullSince : fullNanos;
        return new Session(Map.of("limit", (long) limit, "callbacks", (long) callbacks,
                "entered", entered, "exited", exited, "fullNanos", total, "occupiedNanos", occupiedNanos),
                Map.copyOf(callbacksByQueue));
    }

    /**
     * 按当前分配的 Broker 请求一次主题消费统计，返回各队列的 Broker 位点。
     * @param current 场次的锁票订阅
     * @param queues 客户端当前分配的锁票队列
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
     * 汇集一刻的整体占用和各队列回调占用。
     * @param totals 累计次数及当前占用
     * @param byQueue 各队列当前占用
     */
    private record Session(Map<String, Long> totals, Map<MessageQueue, Integer> byQueue) {
    }
}
