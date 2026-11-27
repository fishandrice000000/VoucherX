package com.voucherx.redemption;

import java.time.Instant;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestAttribute;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestParam;

import tools.jackson.databind.annotation.JsonDeserialize;

/**
 * 商家同步核销与按本商家原号查询的 HTTP 契约。认证层先检查商家身份，未登录或主体类型错误分别返回 401、403，格式错误返回 400，错误体见 {@link com.voucherx.http.ApiProblem}。
 */
public interface RedemptionController {

    /**
     * 先查本商家原号，成功重放即使跨过用券截止也返回原核销时间。同号换券、已被其他请求核销、未到用券时间或已过期返回 409，券不存在或不适用本商家统一返回 404 INVALID_COUPON。
     * <p>提交结果未知返回 503 OUTCOME_UNKNOWN，收银台须保留原号查回。确认未提交的临时依赖故障返回 503 TEMPORARILY_UNAVAILABLE，内部故障返回 500 INTERNAL_ERROR。
     *
     * @param merchantId 认证层提供的商家编号
     * @param arrivedAt 服务端本次入口到达时刻，用于检查使用窗口
     * @param request 当前消费的券和商家原核销号
     * @return 本次写成或按原号同券查到成功时返回 200 和同一回执
     */
    @PostMapping(path = "/api/merchant/redemptions", consumes = MediaType.APPLICATION_JSON_VALUE, produces = MediaType.APPLICATION_JSON_VALUE)
    ResponseEntity<RedemptionReceipt> redeem(@RequestAttribute("voucherx.merchantId") long merchantId,
            @RequestAttribute("voucherx.arrivedAt") Instant arrivedAt, @RequestBody RedeemRequest request);

    /**
     * 只读该商家的原请求。暂未查到成功时返回 404 REDEMPTION_NOT_FOUND，先前事务仍可能在提交。主库无法读取时返回 503 TEMPORARILY_UNAVAILABLE。
     * 查询答复使用 {@code Cache-Control: no-store}，收银台再次核实时重新读取主库。
     *
     * @param merchantId 认证层提供的商家编号
     * @param requestNo 商家生成并保存的原核销号，作为查询参数传递，最多 128 个 UTF-8 字节
     * @return 查到已提交记录时返回 200 和原回执，收银台凭这份回执确认抵扣
     */
    @GetMapping(path = "/api/merchant/redemptions", produces = MediaType.APPLICATION_JSON_VALUE)
    ResponseEntity<RedemptionReceipt> find(@RequestAttribute("voucherx.merchantId") long merchantId,
            @RequestParam("requestNo") String requestNo);

    /**
     * 商家收银台一次抵扣的 JSON 正文。提交后超时须用相同请求号与原券核实。
     *
     * @param requestNo 该商家生成的非空白核销请求号，区分大小写，最多 128 个 UTF-8 字节
     * @param couponId 本次消费准备使用的正整数券号
     */
    @JsonDeserialize(using = RedeemRequestDeserializer.class)
    public record RedeemRequest(String requestNo, long couponId) {
    }
}
