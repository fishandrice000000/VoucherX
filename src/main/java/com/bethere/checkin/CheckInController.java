package com.bethere.checkin;

import java.time.Instant;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestAttribute;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestParam;

import com.bethere.identity.AuthenticatedOrganizer;
import com.bethere.http.RequestArrivalFilter;

import tools.jackson.databind.annotation.JsonDeserialize;

/**
 * 主办方同步验票与按本主办方原号查询的 HTTP 契约。认证层先检查主办方身份，未登录或主体类型错误分别返回 401、403，格式错误返回 400，错误体见 {@link com.bethere.http.ApiProblem}。
 */
public interface CheckInController extends AuthenticatedOrganizer {

    /**
     * 先查本主办方原号，成功重放即使跨过入场截止也返回原验票时间。同号换票、已被其他请求验票、未到入场时间或已过期返回 409，票不存在或不适用本主办方统一返回 404 INVALID_TICKET。
     * <p>提交结果未知返回 503 OUTCOME_UNKNOWN，验票终端须保留原号查回。确认未提交的临时依赖故障返回 503 TEMPORARILY_UNAVAILABLE，内部故障返回 500 INTERNAL_ERROR。
     *
     * @param organizerId 认证层提供的主办方编号
     * @param arrivedAt 服务端本次入口到达时刻，用于检查入场窗口
     * @param request 当前入场的票和主办方原验票号
     * @return 本次写成或按原号同票查到成功时返回 200 和同一回执
     */
    @PostMapping(path = "/api/organizer/check-ins", consumes = MediaType.APPLICATION_JSON_VALUE, produces = MediaType.APPLICATION_JSON_VALUE)
    ResponseEntity<CheckInReceipt> checkIn(@RequestAttribute(ORGANIZER_ID) long organizerId,
            @RequestAttribute(RequestArrivalFilter.ARRIVED_AT) Instant arrivedAt, @RequestBody CheckInRequest request);

    /**
     * 只读该主办方的原请求。暂未查到成功时返回 404 CHECK_IN_NOT_FOUND，先前事务仍可能在提交。主库无法读取时返回 503 TEMPORARILY_UNAVAILABLE。
     * 查询答复使用 {@code Cache-Control: no-store}，验票终端再次核实时重新读取主库。
     *
     * @param organizerId 认证层提供的主办方编号
     * @param requestNo 主办方生成并保存的原验票号，作为查询参数传递，最多 128 个 UTF-8 字节
     * @return 查到已提交记录时返回 200 和原回执，验票终端凭这份回执确认入场
     */
    @GetMapping(path = "/api/organizer/check-ins", produces = MediaType.APPLICATION_JSON_VALUE)
    ResponseEntity<CheckInReceipt> find(@RequestAttribute(ORGANIZER_ID) long organizerId,
            @RequestParam("requestNo") String requestNo);

    /**
     * 主办方验票终端一次入场的 JSON 正文。提交后超时须用相同请求号与原票核实。
     *
     * @param requestNo 该主办方生成的非空白验票请求号，区分大小写，最多 128 个 UTF-8 字节
     * @param ticketId 本次入场准备使用的正整数票号
     */
    @JsonDeserialize(using = CheckInRequestDeserializer.class)
    public record CheckInRequest(String requestNo, long ticketId) {
    }
}
