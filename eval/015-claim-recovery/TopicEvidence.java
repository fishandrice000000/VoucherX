import java.nio.charset.StandardCharsets;
import java.util.UUID;

import org.apache.rocketmq.client.consumer.DefaultMQPullConsumer;
import org.apache.rocketmq.client.consumer.PullStatus;
import org.apache.rocketmq.common.message.MessageQueue;

/** 在隔离试验结束后独立读取发券主题的全部队列，不提交业务消费组的位点。 */
@SuppressWarnings("deprecation")
final class TopicEvidence {
    /**
     * 连接本场 NameServer，按队列输出边界、消息行和完成回执。
     * @param args NameServer 地址、主题名、预期队列数
     * @throws Exception 路由数量错误、Broker 拒绝读取或位点覆盖不完整
     */
    public static void main(String[] args) throws Exception {
        var reader = new DefaultMQPullConsumer("vx015_evidence_" + UUID.randomUUID().toString().replace("-", ""));
        reader.setNamesrvAddr(args[0]);
        reader.setVipChannelEnabled(false);
        reader.start();
        try {
            var queues = reader.fetchSubscribeMessageQueues(args[1]);
            if (queues.size() != Integer.parseInt(args[2])) {
                throw new IllegalStateException("主题队列数不符");
            }
            for (MessageQueue queue : queues) {
                readQueue(reader, queue);
            }
            System.out.println("END\t" + queues.size());
        } finally {
            reader.shutdown();
        }
    }

    /**
     * 从隔离主题的零位点读至冻结的末位点，并检查原号和实际消息来源。
     * @param reader 独立只读消费客户端
     * @param queue 本次读取的发券队列
     * @throws Exception 位点过期、消息缺失、消息属性错误或 Broker 请求失败
     */
    private static void readQueue(DefaultMQPullConsumer reader, MessageQueue queue) throws Exception {
        long cursor = reader.minOffset(queue);
        long end = reader.maxOffset(queue);
        int id = queue.getQueueId();
        if (cursor != 0 || end < cursor) {
            throw new IllegalStateException("主题历史不完整");
        }
        System.out.printf("QUEUE\t%d\t%d\t%d%n", id, cursor, end);
        while (cursor < end) {
            var result = reader.pull(queue, "*", cursor, (int) Math.min(128, end - cursor));
            if (result.getPullStatus() != PullStatus.FOUND || result.getMsgFoundList().isEmpty()) {
                throw new IllegalStateException("队列位点缺失 " + id + "/" + cursor);
            }
            for (var message : result.getMsgFoundList()) {
                String request = new String(message.getBody(), StandardCharsets.UTF_8);
                if (message.getQueueOffset() != cursor || !request.equals(message.getKeys())
                        || !UUID.fromString(request).toString().equals(request)) {
                    throw new IllegalStateException("原号或队列位点不符 " + id + "/" + cursor);
                }
                System.out.printf("MESSAGE\t%d\t%d\t%d\t%s\t%s\t%s%n", id, cursor, message.getStoreTimestamp(),
                        request, message.getUserProperty("VX_GENERATION"), message.getUserProperty("VX_DELIVERY"));
                cursor++;
            }
            if (result.getNextBeginOffset() != cursor || cursor > end) {
                throw new IllegalStateException("Broker 下一个位点不连续");
            }
        }
        if (reader.maxOffset(queue) != end) {
            throw new IllegalStateException("读取期间主题仍有新投递");
        }
    }
}
