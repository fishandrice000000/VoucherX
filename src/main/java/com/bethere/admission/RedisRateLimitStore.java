package com.bethere.admission;

import com.bethere.common.ResultUnavailableException;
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
     * @return Redis 实际生效配置以及同一次操作取得的账本余额
     * @throws ResultUnavailableException 调速确认丢失，调用方保留原轮次与目标
     */
    RateUpdate apply(AppliedRate target) throws ResultUnavailableException;

    /**
     * 一轮全局令牌补充配置。
     *
     * @param round Java 调速任务单调分配的轮次
     * @param tokensPerSecond 该轮对应的每秒令牌数
     */
    public record AppliedRate(long round, long tokensPerSecond) {
    }

    /**
     * Redis 调速脚本原子返回的生效值和余额。旧轮和同轮只读已保存的余额及补充时刻。
     * @param effective 令牌桶实际生效的轮次及速率
     * @param kind 调速应用方式。首次初始化、较新轮应用或已有轮次回读
     * @param creditMilli 按千分之一令牌计的已保存余额。尚无令牌交易时为空
     * @param creditAtMs Redis 账本保存的最近补充时刻。尚无令牌交易时为空
     */
    public record RateUpdate(AppliedRate effective, String kind, Long creditMilli, Long creditAtMs) {
    }
}
