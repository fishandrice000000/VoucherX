package com.bethere.messaging;

import java.util.List;
import java.util.Locale;
import org.springframework.boot.context.properties.ConfigurationProperties;
import com.bethere.order.lock.LockDeliveryProperties;
import com.bethere.payment.PaymentConfirmed;

/**
 * 选择本实例启动的订阅和各业务专池。
 * @param mode 共享两个标签或按标签隔离
 * @param lockOrder 锁票资源
 * @param issueTicket 出票资源
 */
@ConfigurationProperties("bethere.background")
public record ConsumerSettings(Mode mode, Lane lockOrder, Lane issueTicket) {
    /** 消费模式在实例启动时确定。 */
    public enum Mode {
        SHARED, ISOLATED
    }

    /**
     * 单个标签的线程和数据库资源分别可调。
     * @param concurrency SDK 回调线程数
     * @param minimumIdle 专池目标最小空闲
     * @param maximumPoolSize 专池连接上限
     */
    public record Lane(int concurrency, int minimumIdle, int maximumPoolSize) {
        /**
         * 在启动时核对资源预算。
         * @param concurrency 回调线程数
         * @param minimumIdle 空闲连接下限
         * @param maximumPoolSize 连接上限
         * @throws IllegalArgumentException 并发或上限非正、空闲数为负或超过上限
         */
        public Lane {
            if (concurrency < 1 || maximumPoolSize < 1 || minimumIdle < 0 || minimumIdle > maximumPoolSize) {
                throw new IllegalArgumentException("消费线程和池上限须为正，最小空闲须在零与上限之间");
            }
        }
    }

    /**
     * 一个 SDK 消费客户端的完整订阅。
     * @param group 持久消费位点所属的组
     * @param tag 主题过滤表达式
     * @param concurrency 该客户端回调线程数
     */
    public record Subscription(String group, String tag, int concurrency) {
        /**
         * 核实交付符合本组订阅，未知类型由业务处理器拒绝。
         * @param delivered Broker 实际交付的标签
         * @return 标签位于订阅集合时为真
         */
        public boolean accepts(String delivered) {
            return tag.equals(delivered)
                    || (SHARED_TAGS.equals(tag)
                            && ("LOCK_ORDER".equals(delivered) || PaymentConfirmed.TAG.equals(delivered)));
        }
    }

    /** 共享客户端只接收现行两种消息。 */
    private static final String SHARED_TAGS = "LOCK_ORDER || " + PaymentConfirmed.TAG;

    /** 隔离模式支持的业务标签，对应生产者和业务表待办。 */
    public static final List<String> TAGS = List.of("LOCK_ORDER", PaymentConfirmed.TAG);

    /**
     * 取得给定标签的资源预算。
     * @param tag 业务标签
     * @return 该标签配置
     * @throws IllegalArgumentException 未知业务标签
     */
    public Lane lane(String tag) {
        return switch (tag) {
            case "LOCK_ORDER" -> lockOrder;
            case PaymentConfirmed.TAG -> issueTicket;
            default -> throw new IllegalArgumentException("未知消费标签 " + tag);
        };
    }

    /**
     * 生成组名后缀、配置路径及池名共用的业务名称。
     * @param tag 业务标签
     * @return 小写连字符业务名
     */
    public static String name(String tag) {
        if (PaymentConfirmed.TAG.equals(tag)) {
            return "issue-ticket";
        }
        return tag.toLowerCase(Locale.ROOT).replace('_', '-');
    }

    /**
     * 从同一份路由配置生成全部订阅，客户端各自持有回调队列。
     * @param mq 共享组名和历史并发配置
     * @return 本次部署必须成功启动的客户端
     */
    public List<Subscription> subscriptions(LockDeliveryProperties mq) {
        if (mode == Mode.SHARED) {
            return List.of(new Subscription(mq.consumerGroup(), SHARED_TAGS, mq.consumerConcurrency()));
        }
        return TAGS.stream().map(tag -> new Subscription(mq.consumerGroup() + "-" + name(tag), tag,
                lane(tag).concurrency())).toList();
    }
}
