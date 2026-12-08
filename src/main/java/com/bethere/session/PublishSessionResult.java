package com.bethere.session;

/**
 * 一次发布或原号重放的结果。只有场次和全部库存桶的主库事务已确认提交，调用方才能取得场次号。
 */
public sealed interface PublishSessionResult {

    /**
     * 一场已经发布的场次。原号原配置重放可取回同一场次号。
     *
     * @param sessionId 已提交的场次编号
     * @param firstPublication 本调用首次提交场次时为真，查回原发布时为假
     */
    public record Published(long sessionId, boolean firstPublication) implements PublishSessionResult {
    }

    /**
     * 发布调用未取得成功回执时的处理依据。
     */
    public enum Problem implements PublishSessionResult {
        /**
         * 场次名称、票价、库存、桶数或售票时段不符合发布要求，或首次创建的请求在售票截止时或之后到达。
         */
        INVALID_CONFIGURATION,

        /**
         * 该主办方的原号已用于一份不同的配置。
         */
        REQUEST_CONFLICT,

        /**
         * 依赖暂不可用，已确认本次未提交，或发布号冲突后暂时读不到已提交的场次。
         */
        UNAVAILABLE,

        /**
         * 提交确认丢失，主办方须以原号和原配置重提。
         */
        OUTCOME_UNKNOWN
    }
}
