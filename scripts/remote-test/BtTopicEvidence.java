import java.nio.charset.StandardCharsets;
import java.util.UUID;

import org.apache.rocketmq.client.consumer.DefaultMQPullConsumer;
import org.apache.rocketmq.client.consumer.PullStatus;
import org.apache.rocketmq.common.message.MessageQueue;

/** 实验进程退出后逐队列读取冻结的票务消息，只使用本场私有的证据消费组。 */
@SuppressWarnings("deprecation")
final class BtTopicEvidence {
    /**
     * 输出每个队列的首末位点、每条记录以及八个队列完整结束的回执。
     * @param args 本场 NameServer 地址、业务主题和预期队列数
     * @throws Exception 队列数不符、位点不连续、业务号或投递来源缺失
     */
    public static void main(String[] args) throws Exception {
        var reader = new DefaultMQPullConsumer("bt_evidence_" + UUID.randomUUID().toString().replace("-", ""));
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
     * 读取零位点至本次终点，核实业务号、关联标签、投递来源及队列位点。
     * @param reader 使用评测消费组的只读客户端
     * @param queue 当前隔离主题中的一条队列
     * @throws Exception Broker 位点丢失、读取失败或业务记录不完整
     */
    private static void readQueue(DefaultMQPullConsumer reader, MessageQueue queue) throws Exception {
        long cursor = reader.minOffset(queue);
        long end = reader.maxOffset(queue);
        int id = queue.getQueueId();
        if (cursor != 0 || end < 0) {
            throw new IllegalStateException("本场队列缺少零位点");
        }
        System.out.printf("QUEUE\t%d\t%d\t%d%n", id, cursor, end);
        while (cursor < end) {
            var result = reader.pull(queue, "*", cursor, (int) Math.min(128, end - cursor));
            if (result.getPullStatus() != PullStatus.FOUND || result.getMsgFoundList().isEmpty()) {
                throw new IllegalStateException("未能读取队列位点 " + id + "/" + cursor);
            }
            for (var message : result.getMsgFoundList()) {
                String key = new String(message.getBody(), StandardCharsets.UTF_8);
                String origin = message.getUserProperty("BT_DELIVERY");
                if (cursor != message.getQueueOffset() || !key.equals(message.getKeys())
                        || !("first".equals(origin) || "retry".equals(origin))) {
                    throw new IllegalStateException("队列位点、业务号或投递来源不符");
                }
                System.out.printf("MESSAGE\t%d\t%d\t%d\t%s\t%s\t%s%n", id, cursor++, message.getStoreTimestamp(),
                        key, message.getTags(), origin);
            }
            if (result.getNextBeginOffset() != cursor || cursor > end) {
                throw new IllegalStateException("队列不连续");
            }
        }
        if (reader.maxOffset(queue) != end) {
            throw new IllegalStateException("本场快照后新增消息");
        }
    }
}
