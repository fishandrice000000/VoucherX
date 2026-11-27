package com.voucherx.admission;

import com.voucherx.common.ResultUnavailableException;
import java.util.Optional;

/**
 * 全平台 Redis 令牌桶的调速边界。Java 重启读取最后生效轮次，新轮次单调递增，回复未知用同轮同目标重试。
 */
public interface RedisRateLimitStore {

    /**
     * 读令牌桶最后确认应用的轮次和速率，供重启接续或核实未知回复。
     *
     * @return 已生效配置，可信读取确无初始配置时为空
     * @throws ResultUnavailableException 无法读取可信的轮次与速率
     */
    Optional<AppliedRate> current() throws ResultUnavailableException;

    /**
     * 在一次 Redis 操作中比较轮次。新轮按目标应用一次，同轮或旧轮返回当前生效值。重放保留现有令牌及补充时刻。
     *
     * @param target 本轮目标，重试须保持同一轮次及速率
     * @return Redis 实际生效的轮次与速率
     * @throws ResultUnavailableException 调速确认丢失，调用方保留原轮次与目标
     */
    AppliedRate apply(AppliedRate target) throws ResultUnavailableException;

    /**
     * 一轮全局令牌补充配置。
     *
     * @param round Java 调速任务单调分配的轮次
     * @param tokensPerSecond 该轮对应的每秒令牌数
     */
    public record AppliedRate(long round, long tokensPerSecond) {
    }
}
