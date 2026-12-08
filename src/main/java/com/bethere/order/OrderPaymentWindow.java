package com.bethere.order;

import java.math.BigDecimal;
import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/**
 * 锁票完成后提供给观众的完整付款时间。
 * @param paymentWindow 每笔新建订单适用的时长，默认十分钟
 */
@ConfigurationProperties("bethere.order")
public record OrderPaymentWindow(@DefaultValue("10m") Duration paymentWindow) {
    /**
     * 校验付款时长可用于主库计算。
     * @param paymentWindow 正时长
     * @throws IllegalArgumentException 时长未设置、非正或超出数据库十进制定点范围
     */
    public OrderPaymentWindow {
        if (paymentWindow == null || !paymentWindow.isPositive()
                || paymentWindow.getSeconds() >= 100_000_000_000_000_000L) {
            throw new IllegalArgumentException("bethere.order.payment-window 须为正且秒数小于 10^17");
        }
    }

    /**
     * 精确转换为主库存储的十进制秒，保留配置中的纳秒。
     * @return 固化到订单的付款秒数
     */
    public BigDecimal seconds() {
        return BigDecimal.valueOf(paymentWindow.getSeconds()).add(BigDecimal.valueOf(paymentWindow.getNano(), 9));
    }
}
