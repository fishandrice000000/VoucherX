package com.bethere.mock;

import java.net.URI;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.ThreadLocalRandom;
import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * 渠道启动时读取的回调与故障配置。
 * @param callbackUrl 平台回调的绝对地址
 * @param callback 发送预算与有限重试
 * @param artificialDelay 渠道 HTTP 处理延时
 * @param faultInjection 实验启用的故障及指定原号
 * @param payDelayMinMillis 付款独立延时下界，毫秒
 * @param payDelayMaxMillis 付款独立延时上界，毫秒
 * @param observationRunId 评测分配的运行号
 * @param observationToken 评测专用凭据，空值关闭
 */
@ConfigurationProperties("bethere.mock")
public record ChannelSettings(URI callbackUrl, Callback callback, Duration artificialDelay,
        FaultInjection faultInjection, int payDelayMinMillis, int payDelayMaxMillis,
        String observationRunId, String observationToken) {
    /** 启动前检查目的地址、人工延时与故障选择。
     * @param callbackUrl 平台回调地址
     * @param callback 发送参数
     * @param artificialDelay 处理延时
     * @param faultInjection 故障设置
     * @param payDelayMinMillis 付款独立延时下界，毫秒
     * @param payDelayMaxMillis 付款独立延时上界，毫秒
     * @param observationRunId 控制面运行号
     * @param observationToken 控制面凭据
     */
    public ChannelSettings {
        if (callbackUrl == null || !List.of("http", "https").contains(callbackUrl.getScheme())
                || callbackUrl.getHost() == null) {
            throw new IllegalArgumentException("bethere.mock.callback-url 必须为 HTTP 绝对地址");
        }
        if (artificialDelay == null || artificialDelay.isNegative()) {
            throw new IllegalArgumentException("bethere.mock.artificial-delay 必须非负");
        }
        if (payDelayMinMillis < 0 || payDelayMaxMillis < payDelayMinMillis) {
            throw new IllegalArgumentException("付款模拟延时边界须非负且递增");
        }
        observationRunId = observationRunId == null ? "" : observationRunId;
        observationToken = observationToken == null ? "" : observationToken;
        if (observationToken.isEmpty() != observationRunId.isEmpty()
                || (!observationToken.isEmpty() && (observationToken.length() < 32 || observationRunId.isBlank()))) {
            throw new IllegalArgumentException("渠道控制面须成对设置运行号和至少 32 字符的独立凭据");
        }
    }

    /** 选择此次命令在裁决前等待的时长，独立付款范围启用时取代共享延时。
     * @param operation 当前渠道操作
     * @return 生效的等待时长
     */
    Duration delay(String operation) {
        if ("pay".equals(operation) && payDelayMaxMillis > 0) {
            return Duration.ofMillis(ThreadLocalRandom.current().nextLong(payDelayMinMillis, 1L + payDelayMaxMillis));
        }
        return artificialDelay;
    }

    /**
     * 每条通知独立保留相同编号，达到次数上限后停止发送。
     * @param connectTimeout 建连时限
     * @param callTimeout 整次请求时限
     * @param maxAttempts 尝试上限
     * @param retryDelays 各次失败后的等待时间
     */
    public record Callback(Duration connectTimeout, Duration callTimeout, int maxAttempts, List<Duration> retryDelays) {
        /** 校验 HTTP 预算与重试序列。
         * @param connectTimeout 建连时限
         * @param callTimeout 调用时限
         * @param maxAttempts 总尝试次数
         * @param retryDelays 失败等待时间
         */
        public Callback {
            retryDelays = retryDelays == null ? List.of() : List.copyOf(retryDelays);
            if (connectTimeout == null || callTimeout == null || !connectTimeout.isPositive()
                    || !callTimeout.isPositive()
                    || connectTimeout.compareTo(callTimeout) > 0) {
                throw new IllegalArgumentException(
                        "bethere.mock.callback.connect-timeout 必须为正且不超过 bethere.mock.callback.call-timeout");
            }
            if (maxAttempts <= 0 || retryDelays.size() != maxAttempts - 1
                    || retryDelays.stream().anyMatch(d -> !d.isPositive())) {
                throw new IllegalArgumentException(
                        "bethere.mock.callback.retry-delays 必须均为正且数量等于 bethere.mock.callback.max-attempts 减一");
            }
        }
    }

    /**
     * 按付款尝试号、支付单号或通知号选择故障；星号表示所有原号。
     * @param enabled 是否启用
     * @param mode DECLINE、LOSE_REPLY、DROP_CALLBACK、UNAVAILABLE
     * @param targets 故障命中的原号
     */
    public record FaultInjection(boolean enabled, String mode, List<String> targets) {
        /** 验证启用的故障模式和目标。
         * @param enabled 是否启用
         * @param mode 实验故障模式
         * @param targets 原号集合
         */
        public FaultInjection {
            targets = targets == null ? List.of() : List.copyOf(targets);
            if (enabled
                    && (mode == null || !List.of("DECLINE", "LOSE_REPLY", "DROP_CALLBACK", "UNAVAILABLE").contains(mode)
                            || targets.isEmpty())) {
                throw new IllegalArgumentException("bethere.mock.fault-injection.enabled 启用时须配置有效 mode 和 targets");
            }
        }

        /** 核对故障类型与原号。
         * @param required 当前故障点
         * @param id 支付单号或尝试号
         * @return 是否注入该故障
         */
        boolean hits(String required, String id) {
            return enabled && required.equals(mode) && (targets.contains("*") || targets.contains(id));
        }
    }
}
