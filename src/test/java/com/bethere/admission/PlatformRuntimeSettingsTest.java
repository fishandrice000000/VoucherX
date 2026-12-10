package com.bethere.admission;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.*;
import java.io.IOException;
import java.sql.SQLException;
import javax.sql.DataSource;
import com.bethere.order.OrderPaymentWindow;
import com.bethere.order.lock.LockDeliveryProperties;
import com.bethere.payment.PaymentSettings;
import com.bethere.purchase.PurchaseProcessingProperties;
import com.bethere.purchase.RegistrationSettings;
import com.bethere.reservation.RedisPurchaseProperties;
import com.bethere.reservation.PendingCacheSettings;
import com.bethere.session.PublicationInventorySettings;
import com.zaxxer.hikari.HikariDataSource;
import org.junit.jupiter.api.Test;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.context.ApplicationContext;
import org.springframework.core.io.support.ResourcePropertySource;
import org.springframework.mock.env.MockEnvironment;
import tools.jackson.databind.json.JsonMapper;

/** 用真实配置绑定和覆盖验证平台审计反映实际行为参数，不泄漏连接及身份秘密。 */
class PlatformRuntimeSettingsTest {
    /** 内部运行覆盖、生效池和未显式设置的默认参数均能进入可解析的单行快照。
     * @throws IOException 无法读取平台打包的配置
     * @throws SQLException 无法展开测试连接池
     */
    @Test
    void selectsEffectiveBudgetOverridesAndOmitsSecrets() throws IOException, SQLException {
        var env = new MockEnvironment().withProperty("bethere.purchase.redis.tokens-per-second", "75")
                .withProperty("bethere.background.mode", "shared")
                .withProperty("bethere.purchase.delivery.consumer-concurrency", "3")
                .withProperty("bethere.purchase.delivery.retry-batch", "17")
                .withProperty("bethere.lookup.pending-cache.max-jitter", "1777ms")
                .withProperty("bethere.breaker.new-payment.cooldown", "7s")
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
        when(app.getBean(PurchaseAdmissionProperties.class))
                .thenReturn(bind.bindOrCreate("bethere.admission", PurchaseAdmissionProperties.class));
        when(app.getBean(RedisPurchaseProperties.class))
                .thenReturn(bind.bindOrCreate("bethere.purchase.redis", RedisPurchaseProperties.class));
        when(app.getBean(LockDeliveryProperties.class))
                .thenReturn(bind.bindOrCreate("bethere.purchase.delivery", LockDeliveryProperties.class));
        when(app.getBean(PendingCacheSettings.class))
                .thenReturn(bind.bindOrCreate("bethere.lookup.pending-cache", PendingCacheSettings.class));
        when(app.getBean(com.bethere.purchase.PurchaseHandoff.class))
                .thenReturn(new com.bethere.purchase.PurchaseHandoff("broker", "private-receipt-secret".repeat(2)));
        when(app.getBean(RegistrationSettings.class))
                .thenReturn(bind.bindOrCreate("bethere.purchase.registration", RegistrationSettings.class));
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
            assertThat(values.get("bethere.recovery.lock-order.batch-size").asInt()).isEqualTo(17);
            assertThat(values.get("bethere.breaker.new-payment.cooldown").asString()).isEqualTo("PT7S");
            assertThat(values.get("bethere.recovery.issue-ticket.first-check-delay").asString()).isEqualTo("PT5S");
            assertThat(values.get("bethere.payment.reconcile.concurrency").asInt()).isEqualTo(4);
            assertThat(values.get("bethere.purchase.registration.mode").asString()).isEqualTo("single");
            assertThat(values.get("bethere.purchase.registration.workers").asInt()).isEqualTo(2);
            assertThat(values.get("bethere.purchase.registration.max-batch-size").asInt()).isEqualTo(32);
            assertThat(values.get("bethere.purchase.registration.queue-capacity").asInt()).isEqualTo(256);
            assertThat(values.get("spring.datasource.hikari.maximum-pool-size").asInt()).isEqualTo(29);
        }
    }
}
