package com.bethere.admission;

import java.time.Duration;
import java.util.Optional;

import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.env.Environment;

/** 分别加载 Redis 新预占、MQ 发送和新付款的滚动窗口；每个实例只采样自己的调用。 */
@Configuration(proxyBeanMethods = false)
public class BreakerConfiguration {
    /** 供 Spring 创建独立熔断器。 */
    public BreakerConfiguration() {
    }

    /**
     * 根据部署参数建立新付款独有的熔断器。
     * @param environment 平台启动配置
     * @return 仅在新付款实际发出前取得许可的熔断器
     */
    @Bean
    CircuitBreaker newPaymentBreaker(Environment environment) {
        return load(environment, "new-payment");
    }

    /**
     * 建立三类业务消息共用的发送熔断器。
     * @param environment 平台启动配置
     * @return MQ 发送端熔断器
     */
    @Bean
    CircuitBreaker mqSendBreaker(Environment environment) {
        return load(environment, "mq-send");
    }

    /**
     * 读取一个依赖的具名预算并验证取值。
     * @param environment 平台启动配置
     * @param operation 依赖名
     * @return 该依赖自己的熔断器或显式旁路
     * @throws IllegalArgumentException 时间或采样阈值超出范围
     */
    static CircuitBreaker load(Environment environment, String operation) {
        String key = "bethere.breaker." + operation + ".";
        var bind = Binder.get(environment);
        try {
            var breaker = new DependencyCircuitBreaker(
                    bind.bind(key + "window", Duration.class).orElse(Duration.ofSeconds(10)),
                    bind.bind(key + "cooldown", Duration.class).orElse(Duration.ofSeconds(3)),
                    bind.bind(key + "minimum-calls", Integer.class).orElse(8),
                    bind.bind(key + "failure-percent", Integer.class).orElse(50),
                    bind.bind(key + "half-open-probes", Integer.class).orElse(2));
            return bind.bind(key + "enabled", Boolean.class).orElse(true) ? breaker : Bypass.INSTANCE;
        } catch (IllegalArgumentException invalid) {
            throw new IllegalArgumentException(
                    key + "window/cooldown/minimum-calls/half-open-probes 须为正，failure-percent 须在 1 至 100", invalid);
        }
    }

    /** 对照模式允许调用通过，始终报告关闭。 */
    public enum Bypass implements CircuitBreaker, CircuitBreaker.Permit {
        /** 无状态旁路许可。 */
        INSTANCE;

        /** @return 共用的无状态许可 */
        public Optional<Permit> tryAcquire() {
            return Optional.of(this);
        }

        /** @return 旁路始终处于正常状态 */
        public State state() {
            return State.CLOSED;
        }

        /** @return 此次调用的正常阶段 */
        public State phaseAtAcquisition() {
            return State.CLOSED;
        }

        /** @param dependencyResponded 显式旁路时无需采样的调用结果 */
        public void complete(boolean dependencyResponded) {
        }

        /** 旁路无在途试探。 */
        public void close() {
        }
    }
}
