package com.bethere.admission;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.within;
import static org.mockito.Mockito.*;
import java.io.IOException;
import java.sql.SQLException;
import java.time.Duration;
import java.util.Map;
import javax.sql.DataSource;
import com.bethere.order.OrderPaymentWindow;
import com.bethere.order.lock.LockDeliveryProperties;
import com.bethere.payment.PaymentSettings;
import com.bethere.payment.PaymentOutboxSettings;
import com.bethere.payment.PaymentExecutionSettings;
import com.bethere.purchase.PurchaseProcessingProperties;
import com.bethere.order.lock.DeadLetterSettings;
import com.bethere.reservation.RedisPurchaseProperties;
import com.bethere.reservation.PendingCacheSettings;
import com.bethere.session.PublicationInventorySettings;
import com.zaxxer.hikari.HikariDataSource;
import org.junit.jupiter.api.Test;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.context.ApplicationContext;
import org.springframework.core.io.support.ResourcePropertySource;
import org.springframework.core.env.StandardEnvironment;
import org.springframework.core.env.SystemEnvironmentPropertySource;
import org.springframework.mock.env.MockEnvironment;
import tools.jackson.databind.json.JsonMapper;

/** 用真实配置绑定和覆盖验证平台审计反映实际行为参数，不泄漏连接及身份秘密。 */
class PlatformRuntimeSettingsTest {
    /**
     * 从打包配置绑定 AIMD 默认值，并通过环境变量切换固定模式和令牌补充速率。
     * @throws IOException 无法读取平台打包的配置
     */
    @Test
    void bindsAdmissionDefaultsAndHonorsEnvironmentOverrides() throws IOException {
        var env = new StandardEnvironment();
        env.getPropertySources().replace(StandardEnvironment.SYSTEM_ENVIRONMENT_PROPERTY_SOURCE_NAME,
                new SystemEnvironmentPropertySource(StandardEnvironment.SYSTEM_ENVIRONMENT_PROPERTY_SOURCE_NAME,
                        Map.of()));
        env.getPropertySources().addLast(new ResourcePropertySource("classpath:application.properties"));
        var binder = Binder.get(env);
        var admission = binder.bindOrCreate("bethere.admission", PurchaseAdmissionProperties.class);
        var redis = binder.bindOrCreate("bethere.purchase.redis", RedisPurchaseProperties.class);
        assertThat(admission.mode()).isEqualTo(PurchaseAdmissionProperties.Mode.AIMD);
        assertThat(redis.tokensPerSecond()).isEqualTo(180);
        assertThat(env.getRequiredProperty("bethere.admission.fixed-rate", Integer.class)).isEqualTo(180);
        assertThat(redis.tokenCapacity()).isEqualTo(50);
        assertThat(admission.minimumRate()).isEqualTo(10);
        assertThat(admission.maximumRate()).isEqualTo(200);
        assertThat(admission.increaseStep()).isEqualTo(20);
        assertThat(admission.decreaseFactor()).isCloseTo(0.80, within(0.000001));
        assertThat(admission.resumeRate()).isEqualTo(50);
        assertThat(admission.resumeLimit()).isEqualTo(60);
        assertThat(admission.warningLimit()).isEqualTo(120);
        assertThat(admission.protectionLimit()).isEqualTo(500);
        assertThat(admission.sampleDelay()).isEqualTo(Duration.ofMillis(250));
        assertThat(admission.sampleValidity()).isEqualTo(Duration.ofSeconds(5));
        assertThat(admission.resumeSamples()).isEqualTo(2);
        assertThat(admission.growthSamples()).isEqualTo(2);

        env.getPropertySources().replace(StandardEnvironment.SYSTEM_ENVIRONMENT_PROPERTY_SOURCE_NAME,
                new SystemEnvironmentPropertySource(StandardEnvironment.SYSTEM_ENVIRONMENT_PROPERTY_SOURCE_NAME,
                        Map.of("BETHERE_ADMISSION_MODE", "fixed", "BETHERE_ADMISSION_FIXED_RATE", "165")));
        var overridden = Binder.get(env);
        assertThat(overridden.bindOrCreate("bethere.admission", PurchaseAdmissionProperties.class).adaptive())
                .isFalse();
        assertThat(overridden.bindOrCreate("bethere.purchase.redis", RedisPurchaseProperties.class).tokensPerSecond())
                .isEqualTo(165);
    }

    /** 内部运行覆盖、生效池和三类熔断的默认参数均能进入可解析的单行快照，外部冷却配置优先于打包默认值。
     * @throws IOException 无法读取平台打包的配置
     * @throws SQLException 无法展开测试连接池
     */
    @Test
    void selectsEffectiveBudgetOverridesAndOmitsSecrets() throws IOException, SQLException {
        var env = new MockEnvironment().withProperty("bethere.purchase.redis.tokens-per-second", "75")
                .withProperty("bethere.background.mode", "shared")
                .withProperty("bethere.purchase.delivery.consumer-concurrency", "3")
                .withProperty("bethere.purchase.dead-letter.batch-size", "17")
                .withProperty("bethere.lookup.pending-cache.max-jitter", "1777ms")
                .withProperty("bethere.redis.uri", "redis://private-key@private-address:6379")
                .withProperty("bethere.payment.channel-base-url", "https://private-address")
                .withProperty("spring.datasource.password", "private-db-password")
                .withProperty("bethere.dev-auth.credentials[0].token", "private-token");
        env.getPropertySources().addLast(new ResourcePropertySource("classpath:application.properties"));
        var bind = Binder.get(env);
        var app = mock(ApplicationContext.class);
        when(app.getBean(com.bethere.messaging.ConsumerSettings.class))
                .thenReturn(bind.bindOrCreate("bethere.background", com.bethere.messaging.ConsumerSettings.class));
        when(app.getEnvironment()).thenReturn(env);
        when(app.getBean(PaymentOutboxSettings.class))
                .thenReturn(bind.bindOrCreate("bethere.payment.outbox", PaymentOutboxSettings.class));
        when(app.getBean(PaymentExecutionSettings.class))
                .thenReturn(bind.bindOrCreate("bethere.payment.executor", PaymentExecutionSettings.class));
        when(app.getBean(PurchaseAdmissionProperties.class))
                .thenReturn(bind.bindOrCreate("bethere.admission", PurchaseAdmissionProperties.class));
        when(app.getBean(RedisPurchaseProperties.class))
                .thenReturn(bind.bindOrCreate("bethere.purchase.redis", RedisPurchaseProperties.class));
        when(app.getBean(LockDeliveryProperties.class))
                .thenReturn(bind.bindOrCreate("bethere.purchase.delivery", LockDeliveryProperties.class));
        when(app.getBean(PendingCacheSettings.class))
                .thenReturn(bind.bindOrCreate("bethere.lookup.pending-cache", PendingCacheSettings.class));
        when(app.getBean(DeadLetterSettings.class))
                .thenReturn(bind.bindOrCreate("bethere.purchase.dead-letter", DeadLetterSettings.class));
        when(app.getBean(PurchaseProcessingProperties.class))
                .thenReturn(bind.bindOrCreate("bethere.purchase", PurchaseProcessingProperties.class));
        when(app.getBean(PublicationInventorySettings.class))
                .thenReturn(bind.bindOrCreate("bethere.inventory", PublicationInventorySettings.class));
        when(app.getBean(OrderPaymentWindow.class))
                .thenReturn(bind.bindOrCreate("bethere.order", OrderPaymentWindow.class));
        when(app.getBean(PaymentSettings.class))
                .thenReturn(bind.bindOrCreate("bethere.payment", PaymentSettings.class));
        try (var primary = new HikariDataSource(); var checkin = new HikariDataSource()) {
            primary.setMaximumPoolSize(29);
            primary.setMinimumIdle(1);
            checkin.setMaximumPoolSize(3);
            checkin.setMinimumIdle(0);
            when(app.getBean(DataSource.class)).thenReturn(primary);
            when(app.getBean("checkinDataSource", DataSource.class)).thenReturn(checkin);
            String line = PlatformRuntimeSettings.snapshot(app);
            assertThat(line).doesNotContain("\n", "private-", "redis.uri", "channel-base-url", "datasource.password",
                    "credentials");
            var root = JsonMapper.builder().build().readTree(line);
            assertThat(root.get("process").asString()).isEqualTo("platform");
            var values = root.get("settings");
            assertThat(values.get("bethere.purchase.handoff").asString()).isEqualTo("broker");
            assertThat(line).doesNotContain("private-receipt-secret");
            assertThat(values.get("bethere.admission.initial-rate").asInt()).isEqualTo(75);
            assertThat(values.get("bethere.lookup.pending-cache.max-jitter").asString()).isEqualTo("PT1.777S");
            assertThat(values.get("bethere.lookup.pending-cache.base-ttl").asString()).isEqualTo("PT5S");
            assertThat(values.get("bethere.background.concurrency").asInt()).isEqualTo(3);
            assertThat(values.get("bethere.purchase.dead-letter.batch-size").asInt()).isEqualTo(17);
            String paymentBreaker = "bethere.breaker.payment-channel.";
            assertThat(values.get(paymentBreaker + "enabled").asBoolean()).isTrue();
            assertThat(values.get(paymentBreaker + "window").asString()).isEqualTo("PT2.5S");
            assertThat(values.get(paymentBreaker + "cooldown").asString()).isEqualTo("PT1S");
            assertThat(values.get(paymentBreaker + "minimum-calls").asInt()).isEqualTo(8);
            assertThat(values.get(paymentBreaker + "failure-percent").asInt()).isEqualTo(50);
            assertThat(values.get(paymentBreaker + "half-open-probes").asInt()).isEqualTo(3);
            assertThat(values.get("bethere.payment.http.call-timeout").asString()).isEqualTo("PT1S");
            for (String dependency : new String[] { "redis", "rocketmq" }) {
                String prefix = "bethere.breaker." + dependency + ".";
                assertThat(values.get(prefix + "window").asString()).isEqualTo("PT10S");
                assertThat(values.get(prefix + "cooldown").asString()).isEqualTo("PT3S");
                assertThat(values.get(prefix + "half-open-probes").asInt()).isEqualTo(2);
            }
            assertThat(values.get("bethere.recovery.issue-ticket.first-check-delay").asString()).isEqualTo("PT30S");
            assertThat(values.get("bethere.payment.merge-prepare").asBoolean()).isTrue();
            assertThat(values.get("bethere.payment.confirmation-contract").asString()).isEqualTo("outbox-v1");
            assertThat(values.get("bethere.payment.outbox.ack-batch-size").asInt()).isEqualTo(32);
            assertThat(values.get("bethere.payment.executor.enabled").asBoolean()).isTrue();
            assertThat(values.get("bethere.payment.executor.concurrency").asInt()).isEqualTo(128);
            assertThat(values.get("bethere.payment.executor.queue-capacity").asInt()).isEqualTo(64);
            assertThat(values.get("bethere.payment.executor.queue-timeout").asString()).isEqualTo("PT0.25S");
            assertThat(values.get("bethere.payment.executor.response-timeout").asString()).isEqualTo("PT5S");
            assertThat(values.get("bethere.payment.confirmation-waiter-capacity").asInt()).isEqualTo(512);
            assertThat(values.has("bethere.payment.confirmation-wait")).isFalse();
            assertThat(values.get("bethere.payment.executor.shutdown-timeout").asString()).isEqualTo("PT10S");
            assertThat(values.get("bethere.payment.reconcile.concurrency").asInt()).isEqualTo(4);
            assertThat(values.get("bethere.purchase.outcome-store").asString()).isEqualTo("ticket_order");
            assertThat(values.get("bethere.purchase.dead-letter.max-rounds").asInt()).isEqualTo(2);
            assertThat(values.get("spring.datasource.hikari.maximum-pool-size").asInt()).isEqualTo(29);

            env.withProperty(paymentBreaker + "cooldown", "7s");
            var overridden = JsonMapper.builder().build().readTree(PlatformRuntimeSettings.snapshot(app));
            assertThat(overridden.get("settings").get(paymentBreaker + "cooldown").asString()).isEqualTo("PT7S");
        }
    }
}
