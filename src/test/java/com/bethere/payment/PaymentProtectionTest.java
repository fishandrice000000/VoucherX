package com.bethere.payment;

import static org.assertj.core.api.Assertions.*;
import java.math.BigDecimal;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;
import org.springframework.boot.context.properties.bind.*;
import org.springframework.boot.context.properties.source.MapConfigurationPropertySource;
import java.util.Map;

/** 固定时钟核对渠道查关共享预算、原单时间边界和支付参数绑定。 */
class PaymentProtectionTest {
    /** 速率和在途各自限制实际调用，未发出的许可可归还。 */
    @Test
    void boundsActualCallsAcrossBothOperations() {
        var t = new AtomicLong(0);
        var settings = new PaymentSettings.Reconcile(2, 2, 1, Duration.ofSeconds(5), Duration.ofSeconds(5));
        var budget = new ReconcileBudget(settings, t::get);
        assertThat(budget.acquire()).isTrue();
        assertThat(budget.acquire()).isFalse();
        budget.release(false);
        assertThat(budget.acquire()).isTrue();
        budget.release(true);
        assertThat(budget.acquire()).isTrue();
        budget.release(true);
        assertThat(budget.acquire()).isFalse();
        t.addAndGet(500_000_000L);
        assertThat(budget.acquire()).isTrue();
        budget.release(true);
    }

    /** 以渠道成功时间裁决定时边界，拒绝篡改金额和截止。 */
    @Test
    void verifiesOriginalBindingAndExclusiveDeadline() {
        var b = new ChannelProtocol.Binding(4, 18000, BigDecimal.TEN);
        var s = new ChannelProtocol.Statement("p", 4, 18000, BigDecimal.TEN, "PAID", "a", "PAID", "t",
                new BigDecimal("9.999999"), null, null, 18000L, null);
        assertThat(s.matches(b)).isTrue();
        assertThat(s.timelyPayment()).isTrue();
        assertThat(s.matches(new ChannelProtocol.Binding(4, 17999, BigDecimal.TEN))).isFalse();
        assertThat(s.matches(new ChannelProtocol.Binding(4, 18000, BigDecimal.ONE))).isFalse();
        assertThat(new ChannelProtocol.Statement("p", 4, 18000, BigDecimal.TEN, "PAID", "a", "PAID", "t",
                BigDecimal.TEN, null, null, 18000L, null).timelyPayment()).isFalse();
    }

    /** 实收与退款状态均需完整字段；单独的退款金额或退款早于实收均须回查。 */
    @Test
    void enforcesPaidAndRefundedFacts() {
        var amountOnly = new ChannelProtocol.Statement("p", 1, 18000, BigDecimal.TEN, "PAID", "a", "PAID", "t",
                BigDecimal.ONE, null, null, 18000L, 18000L);
        assertThat(amountOnly.timelyPayment()).isFalse();
        var early = new ChannelProtocol.Statement("p", 1, 18000, BigDecimal.TEN, "REFUNDED", "a", "PAID", "t",
                BigDecimal.ONE, "r", BigDecimal.ZERO, 18000L, 18000L);
        assertThat(early.timelyPayment()).isFalse();
        var partial = new ChannelProtocol.Statement("p", 1, 18000, BigDecimal.TEN, "REFUNDED", "a", "PAID", "t",
                BigDecimal.ONE, "r", BigDecimal.TEN, 18000L, 9000L);
        assertThat(partial.timelyPayment()).isFalse();
        var full = new ChannelProtocol.Statement("p", 1, 18000, BigDecimal.TEN, "REFUNDED", "a", "PAID", "t",
                BigDecimal.ONE, "r", BigDecimal.TEN, 18000L, 18000L);
        assertThat(full.timelyPayment()).isTrue();
    }

    /** 两类矛盾的关闭回执分别被拒绝，无尝试号的可靠渠道关单只用于整单核实。 */
    @Test
    void rejectsEachContradictoryCloseFieldIndependently() {
        var result = new ChannelProtocol.Statement("p", 1, 18000, BigDecimal.TEN, "CLOSED", "a", "PAID", null, null,
                null, null, null, null);
        assertThat(result.confirmedClosed(true)).isFalse();
        var money = new ChannelProtocol.Statement("p", 1, 18000, BigDecimal.TEN, "CLOSED", "a", "CLOSED", null, null,
                null, null, 18000L, null);
        assertThat(money.confirmedClosed(false)).isFalse();
        var tombstone = new ChannelProtocol.Statement("p", 1, 18000, BigDecimal.TEN, "CLOSED", null, null, null, null,
                null, null, null, null);
        assertThat(tombstone.confirmedClosed(false)).isFalse();
        assertThat(tombstone.confirmedClosed(true)).isTrue();
    }

    /** 默认值、单项覆盖和不合法 HTTP 总预算均经 Spring 真实绑定。 */
    @Test
    void bindsDefaultsOverridesAndRejectsInvalidTimeout() {
        var base = Map.of("bethere.payment.channel-base-url", "http://mock:8080");
        var settings = bind(base);
        assertThat(settings.reconcile().concurrency()).isEqualTo(4);
        assertThat(settings.http().callTimeout()).isEqualTo(Duration.ofSeconds(1));
        var changed = new java.util.HashMap<>(base);
        changed.put("bethere.payment.reconcile.concurrency", "2");
        assertThat(bind(changed).reconcile().concurrency()).isEqualTo(2);
        changed.put("bethere.payment.http.connect-timeout", "2s");
        assertThatThrownBy(() -> bind(changed)).hasRootCauseInstanceOf(IllegalArgumentException.class);
    }

    /** 使用配置绑定器读取测试输入。
     * @param input 完整键值对
     * @return 平台生效的支付配置
     */
    private PaymentSettings bind(Map<String, String> input) {
        return new Binder(new MapConfigurationPropertySource(input))
                .bind("bethere.payment", Bindable.of(PaymentSettings.class)).get();
    }
}
