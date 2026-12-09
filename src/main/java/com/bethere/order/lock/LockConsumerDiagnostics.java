package com.bethere.order.lock;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import com.bethere.messaging.ConsumerSettings;
import org.springframework.boot.actuate.endpoint.annotation.Endpoint;
import org.springframework.boot.actuate.endpoint.annotation.ReadOperation;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;
import io.micrometer.core.instrument.MeterRegistry;

/** 单次抓取当前模式的所有消费组和物理连接池。 */
@Component
@Profile("test")
@Endpoint(id = "lockdiagnostics")
@ConditionalOnProperty(name = "bethere.observation.lock-diagnostics", havingValue = "true")
final class LockConsumerDiagnostics {
    /** 实际注册的组及独立回调计数。 */
    private final Map<String, ConsumerGroupDiagnostics> groups = new LinkedHashMap<>();
    /** 本模式实际使用的 Hikari 池名。 */
    private final Map<String, String> names = new LinkedHashMap<>();
    /** 物理连接池的计量注册表。 */
    private final MeterRegistry meters;

    /**
     * 在启动任何 MQ 客户端前准备本组回调计量。
     * @param meters 物理连接池指标
     * @param mq 主题和基础组名
     * @param settings 本次启动的消费模式
     * @param split HTTP 付款与通知收悉是否使用独立物理池
     * @param ordinaryName 平台普通池实际使用的名称
     */
    LockConsumerDiagnostics(MeterRegistry meters, LockDeliveryProperties mq, ConsumerSettings settings,
            @org.springframework.beans.factory.annotation.Value("${bethere.database.ordinary.split}") boolean split,
            @org.springframework.beans.factory.annotation.Value("${spring.datasource.hikari.pool-name}") String ordinaryName) {
        this.meters = meters;
        for (var subscription : settings.subscriptions(mq)) {
            groups.put(subscription.group(), new ConsumerGroupDiagnostics(mq.topic(), subscription.concurrency()));
        }
        names.put("ordinary", ordinaryName);
        names.put("checkin", "bethere-checkin");
        if (settings.mode() == ConsumerSettings.Mode.ISOLATED) {
            if (split) {
                names.put("payment", "bethere-payment");
                names.put("callback", "bethere-callback");
            }
            for (String tag : ConsumerSettings.TAGS) {
                String name = ConsumerSettings.name(tag);
                names.put(name, "bethere-" + name);
            }
        }
    }

    /**
     * 返回专属于该客户端的计数器。
     * @param group 固定消费组名
     * @return 订阅启动时分配的组计量
     */
    ConsumerGroupDiagnostics group(String group) {
        return groups.get(group);
    }

    /**
     * 读取各组回调占用、客户端缓存与各池借用状态。
     * @param broker 是否同时查询各组 Broker 位点
     * @return 按组名和物理池名分别索引的读数
     */
    @ReadOperation
    public Map<String, Object> read(Boolean broker) {
        var snapshots = new LinkedHashMap<String, Object>();
        groups.forEach((name, group) -> snapshots.put(name, group.read(broker)));
        var pools = new LinkedHashMap<String, Object>();
        names.forEach((key, name) -> pools.put(key, pool(name)));
        return Map.of("groups", snapshots, "pools", pools);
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

}
