package com.voucherx.observation;

import com.voucherx.admission.CircuitBreaker;
import java.time.Duration;

/**
 * 业务计量边界。标签限于操作、阶段等有界值。申请号、券号和追踪标识进入逐笔日志，运行指标供本地采集，业务日志保留逐笔确认事实。
 */
public interface VoucherMetrics {

    /**
     * 在相应事实成立时记录一次入口事件，区分首次受理、原号重放和不同拒绝原因。
     *
     * @param event 本次应计数的一种受理链路事件
     */
    void recordClaim(ClaimEvent event);

    /**
     * 仅在首次提交发券终态时计数并记录受理到终态的耗时。重复消费沿用原业务结果。
     *
     * @param granted 成功产生新券时为真，提交业务失败时为假
     * @param sinceAcceptance 从确认受理提交至确认发券终态的间隔，缺少受理确认时为空
     */
    void recordGrant(boolean granted, Duration sinceAcceptance);

    /**
     * 在提交或查回成功后区分首次抵扣与原号重放，记录本次核销调用耗时。
     *
     * @param firstRedemption 首次成功写入主库时为真
     * @param elapsed 本次入口到答复的耗时
     */
    void recordRedemption(boolean firstRedemption, Duration elapsed);

    /**
     * 只对实际尝试依赖的调用计一次。半开试探归入实际调用，按取得许可时的阶段区分，未用许可和本地拒绝不计入。
     *
     * @param operation Redis 新预占或 MQ 发券发送
     * @param atAdmission 这次许可发放时所属阶段
     * @param outcome 实际回复、连接失败或确认超时
     * @param elapsed 本次实际调用耗时
     */
    void recordCall(Operation operation, CircuitBreaker.State atAdmission, CallOutcome outcome, Duration elapsed);

    /**
     * 记录获得许可前在 Java 本地发生的拒绝，供每类操作独立计算熔断拒绝数。
     *
     * @param operation 拒绝本次调用的熔断操作
     */
    void recordBreakerRejection(Operation operation);

    /**
     * 按实例更新当前熔断阶段，用于区分恢复发送与积压排清。
     *
     * @param operation 该实例保护的操作
     * @param state 当前正常、暂停或半开放行状态
     */
    void recordBreakerState(Operation operation, CircuitBreaker.State state);

    /**
     * 抢券链路中分别计量的事件。
     */
    public enum ClaimEvent {
        /**
         * 确实新取得一份名额。
         */
        NEW_RESERVATION,

        /**
         * 首次确认主库受理提交。
         */
        FIRST_ACCEPTANCE,

        /**
         * 用原号查回或沿用已有事实。
         */
        REPLAY,

        /**
         * 新抢券因积压保护或令牌不足被拒。
         */
        OVERLOAD_REJECTION,

        /**
         * 新预占在 Java 本地因熔断被拒。
         */
        BREAKER_REJECTION,

        /**
         * Redis 明确答复当前名额为零。
         */
        NO_QUOTA
    }

    /**
     * 按依赖操作区分的两个进程内熔断实例。
     */
    public enum Operation {
        /**
         * 各活动共用的 Redis 新预占操作。
         */
        NEW_RESERVATION,

        /**
         * 首投与补发共用的 RocketMQ 发券发送。
         */
        GRANT_MESSAGE_SEND
    }

    /**
     * 本次实际依赖调用的结果种类。
     */
    public enum CallOutcome {
        /**
         * Redis 明确答复或 Broker 确认成功。
         */
        RESPONDED,

        /**
         * 尝试连接失败，依赖请求确定未发出。
         */
        CONNECTION_FAILED,

        /**
         * 命令或消息已经发出但回复超时。
         */
        CONFIRMATION_UNKNOWN
    }
}
