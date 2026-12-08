package com.bethere.order;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import java.time.Duration;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.boot.context.properties.source.MapConfigurationPropertySource;

/** 核对锁票时用于主库裁决和持久化的精确付款秒数。 */
class OrderPaymentWindowTest {
    /** 缺省使用十分钟，可覆盖为带毫秒的非默认窗口。 */
    @Test
    void bindsDefaultAndFractionalWindows() {
        assertThat(new Binder().bindOrCreate("bethere.order", OrderPaymentWindow.class).seconds())
                .isEqualByComparingTo("600");
        var source = new MapConfigurationPropertySource(Map.of("bethere.order.payment-window", "1500ms"));
        assertThat(new Binder(source).bind("bethere.order", OrderPaymentWindow.class).get().seconds())
                .isEqualByComparingTo("1.5");
    }

    /** 零时长不能创建可付款订单，启动失败指向实际业务键。 */
    @Test
    void rejectsZeroWindow() {
        assertThatThrownBy(() -> new OrderPaymentWindow(Duration.ZERO)).isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("bethere.order.payment-window");
    }
}
