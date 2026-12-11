package com.bethere.admission;

import java.sql.SQLException;
import java.time.Duration;
import java.util.Locale;
import java.util.Map;
import java.util.TreeMap;
import javax.sql.DataSource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.context.ApplicationContext;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Component;
import com.bethere.order.OrderPaymentWindow;
import com.bethere.messaging.ConsumerSettings;
import com.bethere.messaging.ConsumerDataSource;
import com.bethere.order.lock.LockDeliveryProperties;
import com.bethere.payment.PaymentSettings;
import com.bethere.purchase.PurchaseProcessingProperties;
import com.bethere.reservation.RedisPurchaseProperties;
import com.bethere.session.PublicationInventorySettings;
import com.zaxxer.hikari.HikariDataSource;
import tools.jackson.databind.json.JsonMapper;

/** 实例就绪时按设计 10 的业务键白名单记录本次平台预算，包含实际消费的内部覆盖。 */
@Component
public class PlatformRuntimeSettings {
    /** 归档器从标记之后截取一整行 JSON。 */
    private static final Logger LOG = LoggerFactory.getLogger(PlatformRuntimeSettings.class);

    /** 从最终完成装配的业务组件读取预算，写入可独立归档的单行 JSON。
     * @param event 已完成初始化的平台上下文
     * @throws SQLException 数据源不能提供平台使用的 Hikari 连接预算
     */
    @EventListener
    public void ready(ApplicationReadyEvent event) throws SQLException {
        LOG.info("BETHERE_RUNTIME_SETTINGS {}", snapshot(event.getApplicationContext()));
    }

    /** 只向快照填入业务数值、模式和时长，按完整键排序方便比对两次运行。
     * @param app 已装配数据源和业务参数的应用
     * @return 可直接解析的单行 JSON
     * @throws SQLException 数据源不能展开为 Hikari 池
     */
    static String snapshot(ApplicationContext app) throws SQLException {
        var out = new TreeMap<String, Object>();
        var bind = Binder.get(app.getEnvironment());
        var admission = app.getBean(PurchaseAdmissionProperties.class);
        var redis = app.getBean(RedisPurchaseProperties.class);
        var mq = app.getBean(LockDeliveryProperties.class);
        var processing = app.getBean(PurchaseProcessingProperties.class);
        out.put("bethere.purchase.handoff", "broker");
        out.put("bethere.payment.confirmation-contract", "outbox-v1");
        out.put("bethere.purchase.outcome-store", "ticket_order");
        var recovery = app.getBean(com.bethere.order.lock.DeadLetterSettings.class);
        out.put("bethere.purchase.dead-letter.scan-delay", recovery.scanDelay());
        out.put("bethere.purchase.dead-letter.cooldown", recovery.cooldown());
        out.put("bethere.purchase.dead-letter.rate-per-second", recovery.ratePerSecond());
        out.put("bethere.purchase.dead-letter.max-rounds", recovery.maxRounds());
        out.put("bethere.purchase.dead-letter.batch-size", recovery.batchSize());
        out.put("bethere.purchase.delivery.pending-alert-age", mq.pendingAlertAge());
        var inventory = app.getBean(PublicationInventorySettings.class);
        var payment = app.getBean(PaymentSettings.class);
        var ordinary = app.getBean(DataSource.class).unwrap(HikariDataSource.class);
        var checkin = app.getBean("checkinDataSource", DataSource.class).unwrap(HikariDataSource.class);
        out.put("spring.datasource.hikari.minimum-idle", ordinary.getMinimumIdle());
        out.put("spring.datasource.hikari.maximum-pool-size", ordinary.getMaximumPoolSize());
        out.put("bethere.check-in.datasource.hikari.minimum-idle", checkin.getMinimumIdle());
        out.put("bethere.check-in.datasource.hikari.maximum-pool-size", checkin.getMaximumPoolSize());
        out.put("bethere.order.payment-window", app.getBean(OrderPaymentWindow.class).paymentWindow());
        out.put("bethere.inventory.default-bucket-count", inventory.defaultBucketCount());
        out.put("bethere.inventory.max-bucket-count", inventory.maxBucketCount());
        out.put("bethere.inventory.max-bucket-attempts", processing.maxBucketAttempts());
        var background = app.getBean(ConsumerSettings.class);
        out.put("bethere.background.mode", background.mode().name().toLowerCase(Locale.ROOT));
        out.put("bethere.background.subscriptions", background.subscriptions(mq));
        boolean split = background.mode() == ConsumerSettings.Mode.ISOLATED
                && app.getBean(com.bethere.messaging.OrdinaryPoolSettings.class).split();
        out.put("bethere.database.ordinary.split", split);
        if (background.mode() == ConsumerSettings.Mode.ISOLATED) {
            var targets = app.getBean(ConsumerDataSource.class).getResolvedDataSources();
            if (split) {
                for (String name : java.util.List.of(ConsumerDataSource.PAYMENT, ConsumerDataSource.CALLBACK)) {
                    var pool = targets.get(name).unwrap(HikariDataSource.class);
                    String prefix = "bethere.database.ordinary." + name + ".";
                    out.put(prefix + "maximum-pool-size", pool.getMaximumPoolSize());
                    out.put(prefix + "minimum-idle", pool.getMinimumIdle());
                }
            }
            for (String tag : ConsumerSettings.TAGS) {
                String prefix = "bethere.background." + ConsumerSettings.name(tag) + ".";
                var pool = targets.get(tag).unwrap(HikariDataSource.class);
                out.put(prefix + "maximum-pool-size", pool.getMaximumPoolSize());
                out.put(prefix + "minimum-idle", pool.getMinimumIdle());
                out.put(prefix + "concurrency", background.lane(tag).concurrency());
            }
        }
        out.put("bethere.background.concurrency", mq.consumerConcurrency());
        out.put("bethere.redis.command-timeout", redis.timeout());
        out.put("bethere.mq.send-timeout", mq.sendTimeout());

        String key = "bethere.admission.";
        out.put(key + "mode", admission.mode().name().toLowerCase(Locale.ROOT));
        out.put(key + "initial-rate",
                admission.adaptive() ? redis.tokensPerSecond() : bind.bind(key + "initial-rate", Integer.class).get());
        out.put(key + "fixed-rate",
                admission.adaptive() ? bind.bind(key + "fixed-rate", Integer.class).get() : redis.tokensPerSecond());
        out.put(key + "token-capacity", redis.tokenCapacity());
        out.put(key + "minimum-rate", admission.minimumRate());
        out.put(key + "maximum-rate", admission.maximumRate());
        out.put(key + "resume-rate", admission.resumeRate());
        out.put(key + "increase-step", admission.increaseStep());
        out.put(key + "decrease-factor", admission.decreaseFactor());
        out.put(key + "resume-limit", admission.resumeLimit());
        out.put(key + "warning-limit", admission.warningLimit());
        out.put(key + "protection-limit", admission.protectionLimit());
        out.put(key + "sample-delay", admission.sampleDelay());
        out.put(key + "sample-validity", admission.sampleValidity());
        out.put(key + "resume-samples", admission.resumeSamples());
        out.put(key + "growth-samples", admission.growthSamples());
        var pending = app.getBean(com.bethere.reservation.PendingCacheSettings.class);
        out.put("bethere.lookup.pending-cache.base-ttl", pending.baseTtl());
        out.put("bethere.lookup.pending-cache.max-jitter", pending.maxJitter());
        for (String branch : new String[] { "post", "get", "verification" }) {
            for (String dimension : new String[] { "per-second", "concurrency" }) {
                String property = "bethere.lookup." + branch + "-" + dimension;
                out.put(property, bind.bind(property, Integer.class).get());
            }
        }
        breaker(out, "redis-reserve", new BreakerConfiguration.Settings(redis.breakerEnabled(), redis.breakerWindow(),
                redis.breakerCooldown(), redis.breakerMinimum(), redis.breakerFailurePercent(), redis.breakerProbes()));
        for (String name : new String[] { "mq-send", "new-payment" }) {
            breaker(out, name, bind.bindOrCreate("bethere.breaker." + name, BreakerConfiguration.Settings.class));
        }

        out.put("bethere.reservation.first-check-delay", redis.inspectionDelay());
        out.put("bethere.reservation.per-version-limit", redis.inspectionPerVersionLimit());
        out.put("bethere.reservation.scan-delay",
                bind.bind("bethere.purchase.inspection-scan-delay", Duration.class).get());
        out.put("bethere.reservation.batch-size", bind.bind("bethere.purchase.inspection-batch", Integer.class).get());
        for (String group : new String[] { "order.close", "refund",
                "recovery.issue-ticket" }) {
            String prefix = "bethere." + group + ".";
            out.put(prefix + "batch-size", bind.bind(prefix + "batch-size", Integer.class).get());
            out.put(prefix + "scan-delay", bind.bind(prefix + "scan-delay", Duration.class).get());
            if (!group.equals("order.close")) {
                out.put(prefix + "retry-interval", bind.bind(prefix + "retry-interval", Duration.class).get());
            }
            if (group.startsWith("recovery.")) {
                out.put(prefix + "first-check-delay", bind.bind(prefix + "first-check-delay", Duration.class).get());
            }
        }
        var executor = app.getBean(com.bethere.payment.PaymentExecutionSettings.class);
        key = "bethere.payment.executor.";
        out.put(key + "enabled", executor.enabled());
        out.put(key + "concurrency", executor.concurrency());
        out.put(key + "queue-capacity", executor.queueCapacity());
        out.put(key + "queue-timeout", executor.queueTimeout());
        out.put(key + "response-timeout", executor.responseTimeout());
        out.put(key + "shutdown-timeout", executor.shutdownTimeout());
        out.put("bethere.payment.merge-prepare", payment.mergePrepare());
        out.put("bethere.payment.confirmation-waiter-capacity", payment.confirmationWaiterCapacity());
        out.put("bethere.payment.callback.threads",
                bind.bind("bethere.payment.callback.threads", Integer.class).orElse(32));
        out.put("bethere.payment.callback.queue-capacity",
                bind.bind("bethere.payment.callback.queue-capacity", Integer.class).orElse(256));
        out.put("bethere.recovery.issue-ticket.deadline-lead",
                bind.bind("bethere.recovery.issue-ticket.deadline-lead", Duration.class).get());
        var box = app.getBean(com.bethere.payment.PaymentOutboxSettings.class);
        key = "bethere.payment.outbox.";
        out.put(key + "send-threads", box.sendThreads());
        out.put(key + "send-queue-capacity", box.sendQueueCapacity());
        out.put(key + "ack-writers", 1);
        out.put(key + "ack-queue-capacity", box.ackQueueCapacity());
        out.put(key + "ack-batch-size", box.ackBatchSize());
        out.put(key + "ack-max-wait", box.ackMaxWait());
        out.put(key + "first-check-delay", box.firstCheckDelay());
        out.put(key + "scan-delay", box.scanDelay());
        out.put(key + "batch-size", box.batchSize());
        out.put(key + "retry-interval", box.retryInterval());
        out.put("bethere.payment.http.connect-timeout", payment.http().connectTimeout());
        out.put("bethere.payment.http.call-timeout", payment.http().callTimeout());
        key = "bethere.payment.reconcile.";
        out.put(key + "rate-per-second", payment.reconcile().ratePerSecond());
        out.put(key + "burst-capacity", payment.reconcile().burstCapacity());
        out.put(key + "concurrency", payment.reconcile().concurrency());
        out.put(key + "first-check-delay", payment.reconcile().firstCheckDelay());
        out.put(key + "retry-interval", payment.reconcile().retryInterval());
        out.replaceAll((k, v) -> v instanceof Duration duration ? duration.toString() : v);
        return JsonMapper.builder().build().writeValueAsString(Map.of("process", "platform", "settings", out));
    }

    /** 将一路熔断器的绑定预算加入快照。
     * @param out 平台键值快照
     * @param name 依赖操作的固定名称
     * @param settings 该操作的有效参数
     */
    private static void breaker(Map<String, Object> out, String name, BreakerConfiguration.Settings settings) {
        String prefix = "bethere.breaker." + name + ".";
        out.put(prefix + "enabled", settings.enabled());
        out.put(prefix + "window", settings.window());
        out.put(prefix + "cooldown", settings.cooldown());
        out.put(prefix + "minimum-calls", settings.minimumCalls());
        out.put(prefix + "failure-percent", settings.failurePercent());
        out.put(prefix + "half-open-probes", settings.halfOpenProbes());
    }
}
