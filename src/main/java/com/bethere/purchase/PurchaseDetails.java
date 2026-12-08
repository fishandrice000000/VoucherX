package com.bethere.purchase;

import com.bethere.order.TicketOrder;
import java.util.UUID;
import com.fasterxml.jackson.annotation.JsonProperty;

/**
 * 用户按原号查回的主库申请详情。四种状态均可查询。成功时携原单，业务失败时携原因，待处理及受理前关闭时两项均为空。
 *
 * @param requestId 用户事先保留的全局申请号
 * @param sessionId 申请绑定的场次
 * @param status 当前已提交状态
 * @param order 仅已锁票时存在，包含持久订单和出票后的票号
 * @param winningRequestId 同账号竞争失败时持久记录的胜方原号
 * @param failureReason 仅业务失败时存在，受理前关闭另由状态表达
 */
public record PurchaseDetails(UUID requestId, long sessionId, PurchaseStatus status, TicketOrder order,
        PurchaseFailureReason failureReason, UUID winningRequestId) {

    /**
     * 申请在主库快照中确认无票时展示与入口一致的结果。
     * @return 暂时无票提示，其他申请为空
     */
    @JsonProperty
    @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
    public String message() {
        return failureReason == PurchaseFailureReason.SOLD_OUT ? com.bethere.http.ApiProblem.TEMPORARILY_SOLD_OUT
                : null;
    }

    /**
     * 读取调用方可见的业务进度，按原单状态区分付款、出票、入场和退款。
     * @return 已建订单的阶段，或该申请的待锁、失败及关闭状态
     */
    @JsonProperty
    public String progress() {
        return order == null ? status.name() : order.status();
    }
}
