package com.bethere.admission;

import org.junit.jupiter.api.Test;
import org.springframework.mock.env.MockEnvironment;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** 使用真实的 Spring 绑定检查默认窗口、独立配置、旁路与启动拒绝。 */
final class BreakerConfigurationTest {
    /** 八个已完成调用中的四次失败足以打开默认窗口，另一依赖的窗口独立。 */
    @Test
    void countsOnlyTheSelectedDependency() {
        var config = new BreakerConfiguration();
        var env = new MockEnvironment();
        CircuitBreaker mq = config.rocketMqBreaker(env);
        CircuitBreaker payment = config.paymentChannelBreaker(env);
        for (int i = 0; i < 8; i++) {
            try (var permit = mq.tryAcquire().orElseThrow()) {
                permit.complete(i < 4);
            }
        }
        assertThat(mq.tryAcquire()).isEmpty();
        assertThat(payment.state()).isEqualTo(CircuitBreaker.State.CLOSED);
    }

    /** 单独旁路一个依赖，其他依赖仍校验自己的失败比例。 */
    @Test
    void bindsTheNamedOverrideAndRejectsInvalidPercentage() {
        var env = new MockEnvironment().withProperty("bethere.breaker.rocketmq.enabled", "false")
                .withProperty("bethere.breaker.payment-channel.failure-percent", "101");
        var config = new BreakerConfiguration();
        assertThat(config.rocketMqBreaker(env)).isSameAs(BreakerConfiguration.Bypass.INSTANCE);
        assertThatThrownBy(() -> config.paymentChannelBreaker(env)).isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("bethere.breaker.payment-channel.");
    }
}
