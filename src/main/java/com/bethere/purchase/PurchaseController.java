package com.bethere.purchase;

import java.time.Instant;
import tools.jackson.databind.annotation.JsonDeserialize;
import java.util.UUID;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestAttribute;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;

/**
 * 用户购票提交及原号查回的 HTTP 契约。认证层提供用户编号，服务入口记录本次到达时刻。未登录或主体类型错误分别返回 401、403，格式错误返回 400，错误体见 {@link com.bethere.http.ApiProblem}。
 */
public interface PurchaseController extends com.bethere.identity.AuthenticatedAudience {

    /**
     * 普通提交和原号核实共用预占原号过滤器，可能已有记录时查主库。原号核实只读取原占用，可信未命中返回 409 RESERVATION_NOT_FOUND，可用原号另行普通提交。已发预占命令或提交结果未知返回 503 OUTCOME_UNKNOWN。
     * <p>售票窗口外、已领、临时无名额、另一在途号或归属冲突返回 409，场次不存在返回 404。入口未就绪、依赖不可用及对新预占的繁忙拒绝返回 503。
     *
     * @param userId 认证层写入的用户编号
     * @param sessionId 路径中要申领的场次
     * @param arrivedAt 服务端在本次调用进入应用时记录的时刻
     * @param request 事先保存的申请号和本次提交意图
     * @return 已持久受理的待处理申请返回 202，Broker 档附带签名受理凭证，已锁票、业务失败或受理前关闭返回 200，正文均为原申请详情
     */
    @PostMapping(path = "/api/sessions/{sessionId}/purchase-requests", consumes = MediaType.APPLICATION_JSON_VALUE, produces = MediaType.APPLICATION_JSON_VALUE)
    ResponseEntity<PurchaseDetails> submit(@RequestAttribute(USER_ID) long userId,
            @PathVariable("sessionId") long sessionId, @RequestAttribute("bethere.arrivedAt") Instant arrivedAt,
            @RequestBody SubmitRequest request);

    /**
     * 先用过滤器排除全新号，可能已预占时读取本人主库申请，成功时附原单，失败时附业务原因。该号不存在或属于其他用户时统一返回 404 PURCHASE_NOT_FOUND，主库无法核实时返回 503 TEMPORARILY_UNAVAILABLE。
     * 查询答复使用 {@code Cache-Control: no-store}，每次查询重新判断。
     *
     * @param userId 认证层写入的用户编号
     * @param requestId 客户端保存的 UUIDv4 申请号
     * @param receipt 可选的本人签名受理凭证，仅证明受理
     * @return 查到本人记录返回 200 和当前详情，包括待处理与关闭状态
     */
    @GetMapping(path = "/api/purchase-requests/{requestId}", produces = MediaType.APPLICATION_JSON_VALUE)
    ResponseEntity<PurchaseDetails> find(@RequestAttribute(USER_ID) long userId,
            @PathVariable("requestId") UUID requestId,
            @RequestHeader(name = PurchaseHandoff.RECEIPT, required = false) String receipt);

    /**
     * 普通提交与原号核实共用的 JSON 正文。同一逻辑申领在多次网络调用中保留同一个号。
     *
     * @param requestId 首次发送前保存的随机 UUIDv4，所有查询和重试沿用
     * @param verifyExistingReservation 省略时为假，表示普通提交。为真时查无主库记录仅可只读核实已有占用
     */
    @JsonDeserialize(using = PurchaseSubmitRequestDeserializer.class)
    public record SubmitRequest(UUID requestId, boolean verifyExistingReservation) {
    }
}
