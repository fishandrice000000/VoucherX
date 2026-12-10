package com.bethere.payment;

import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.*;

/** 绑定平台调用参数并为后台查、关单共同创建一个额度实例。 */
@Configuration
@EnableConfigurationProperties({ PaymentSettings.class, PaymentExecutionSettings.class, PaymentOutboxSettings.class })
class PaymentConfiguration {
    /** 按生效配置创建本进程查、关单共享预算。
     * @param settings 支付平台配置
     * @return 查关单许可分配器
     */
    @Bean
    ReconcileBudget reconcileBudget(PaymentSettings settings) {
        return new ReconcileBudget(settings.reconcile(), System::nanoTime);
    }
}
