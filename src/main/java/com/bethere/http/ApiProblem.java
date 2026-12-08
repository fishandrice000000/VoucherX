package com.bethere.http;

import java.util.UUID;

/**
 * 五个 HTTP 操作共用的非成功答复。客户端按稳定业务码决定查原号、普通重提或结束本次操作。
 *
 * @param code 本次答复的稳定业务码，具体含义和 HTTP 状态由各入口契约约定
 * @param existingRequestId 仅在同一认证用户、同一场次已有另一在途申请时携带那个 UUIDv4，其余情况为空
 */
public record ApiProblem(Code code, UUID existingRequestId) {

    /** Redis 名额为零或锁票时无库存时，给观众的统一提示。 */
    public static final String TEMPORARILY_SOLD_OUT = "暂时没有余票";

    /**
     * 入口暂时没有可抢名额时说明库存仍可能重新放出。
     * @return 无余票提示，其他状态为空
     */
    @com.fasterxml.jackson.annotation.JsonProperty
    @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
    public String message() {
        return code == Code.NO_QUOTA_AVAILABLE ? TEMPORARILY_SOLD_OUT : null;
    }

    /**
     * 对调用方公开的业务码。错误体只给出调用方处理本次操作所需的信息。
     */
    public enum Code {
        /**
         * 400。请求缺字段、标识格式错误或无法解析。
         */
        INVALID_REQUEST,

        /**
         * 401。服务端未取得认证身份。
         */
        UNAUTHENTICATED,

        /**
         * 403。主体类型无权调用本入口。
         */
        FORBIDDEN,

        /**
         * 422。已解析的场次配置不符合票价、数量或时间等发布约束。
         */
        INVALID_CONFIGURATION,

        /**
         * 409。原号与本次场次、主办方发布配置或电子票不匹配，或购票申请号归属冲突。
         */
        REQUEST_CONFLICT,

        /**
         * 503。新预占因过载、熔断或连接失败暂无法进行。
         */
        BUSY,

        /**
         * 409。当前无可抢名额，领取期内可用原号再试。
         */
        NO_QUOTA_AVAILABLE,

        /**
         * 409。本人在同一场次已有在途占用，应使用返回的原号查询。
         */
        OTHER_REQUEST_IN_PROGRESS,

        /**
         * 409。本用户已持有该场次的订单。
         */
        ALREADY_ORDERED,

        /**
         * 409。本次入口到达时刻不在售票窗口内。
         */
        OUTSIDE_PURCHASE_WINDOW,

        /**
         * 503。场次入口正在准备或核查，恢复后可凭原号再试。
         */
        ENTRY_NOT_READY,

        /**
         * 404。提交购票时确认场次不存在。
         */
        SESSION_NOT_FOUND,

        /**
         * 409。只读核实完成且查无本号占用，可携同一号另行普通提交。
         */
        RESERVATION_NOT_FOUND,

        /**
         * 404。本用户暂未查到该号的主库申请。
         */
        PURCHASE_NOT_FOUND,

        /**
         * 404。票无效或不适用于本主办方，二者答复相同。
         */
        INVALID_TICKET,

        /**
         * 409。电子票已被另一笔请求验票。
         */
        ALREADY_CHECKED_IN,

        /**
         * 409。本次调用到达时尚未开始入场。
         */
        NOT_YET_VALID,

        /**
         * 409。本次调用到达时已过入场截止。
         */
        EXPIRED,

        /**
         * 404。该主办方的原验票号暂未查到成功记录。
         */
        CHECK_IN_NOT_FOUND,

        /**
         * 503。依赖暂不可读或本次写入尚未提交，请稍后凭原号再查或重提。
         */
        TEMPORARILY_UNAVAILABLE,

        /**
         * 503。可能已产生效果或原占用未能核实，保留原号查询或核实。
         */
        OUTCOME_UNKNOWN,

        /**
         * 500。服务端遇到内部错误，写入类操作已确认未提交。技术原因记录在服务端日志中。
         */
        INTERNAL_ERROR
    }
}
