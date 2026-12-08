package com.bethere.reservation;

import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * 单节点 Redis 购票及定速令牌配置。Redis 地址为空时仅提供已具备的主库功能。
 * @param uri Redis 连接地址
 * @param timeout 单次连接及脚本等待上限
 * @param tokensPerSecond 全平台每秒生成的令牌数
 * @param tokenCapacity 全平台固定令牌容量
 * @param inspectionDelay 从预占到首次可巡检的间隔
 * @param breakerWindow 新预占的熔断窗口
 * @param breakerCooldown 新预占熔断后的等待时长
 * @param breakerMinimum 新预占的最小样本数
 * @param breakerFailurePercent 新预占熔断的失败百分比
 * @param breakerProbes 新预占半开试探数
 * @param inspectionPerVersionLimit 一轮巡检从单个场次版本最多读取的到期占用数
 * @param breakerEnabled 启用新预占熔断
 * @param cleanupScanCount 旧版清理传给 Redis SCAN 系列命令的 COUNT 提示
 */
@ConfigurationProperties("bethere.purchase.redis")
public record RedisPurchaseProperties(String uri, Duration timeout, int tokensPerSecond, int tokenCapacity,
        Duration inspectionDelay, Duration breakerWindow, Duration breakerCooldown, int breakerMinimum,
        int breakerFailurePercent, int breakerProbes, int inspectionPerVersionLimit, int cleanupScanCount,
        boolean breakerEnabled) {
    /**
     * 验证等待时间、令牌及巡检清理配置处于可用范围。
     * @param uri Redis 连接地址
     * @param timeout 连接及脚本等待上限
     * @param tokensPerSecond 每秒补充的令牌数
     * @param tokenCapacity 令牌容量
     * @param inspectionDelay 首次预占检查间隔
     * @param breakerWindow 熔断采样窗口
     * @param breakerCooldown 熔断冷却期
     * @param breakerMinimum 熔断最少样本
     * @param breakerFailurePercent 熔断故障百分比
     * @param breakerProbes 半开试探数
     * @param inspectionPerVersionLimit 每场次版本的巡检记录上限
     * @param breakerEnabled 启用新预占熔断
     * @param cleanupScanCount 每页旧版清理的 Redis COUNT 提示
     * @throws IllegalArgumentException 等待时间或令牌配置无效，或巡检上限、清理提示非正
     */
    public RedisPurchaseProperties {
        if (timeout.toMillis() < 1 || inspectionDelay.toMillis() < 1
                || inspectionDelay.compareTo(Duration.ofDays(1)) > 0
                || tokensPerSecond < 1 || tokenCapacity < 1 || inspectionPerVersionLimit < 1 || cleanupScanCount < 1) {
            throw new IllegalArgumentException("无效的 Redis 购票配置");
        }
    }

    /**
     * 判断是否为当前应用配置了 Redis。
     * @return 可启用预占及首版开放任务时为真
     */
    public boolean enabled() {
        return uri != null && !uri.isBlank();
    }
}
