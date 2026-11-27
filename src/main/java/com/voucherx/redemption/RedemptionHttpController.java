package com.voucherx.redemption;

import java.nio.charset.StandardCharsets;
import java.time.Instant;

import org.springframework.http.CacheControl;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.http.converter.HttpMessageNotReadableException;
import org.springframework.web.bind.MissingServletRequestParameterException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestController;

import com.voucherx.common.ResultUnavailableException;
import com.voucherx.http.ApiProblem;
import com.voucherx.http.ApiProblemException;
import com.voucherx.redemption.RedemptionResult.Problem;
import com.voucherx.redemption.RedemptionResult.Succeeded;

/** 接收可信商家身份，将核销提交与原号查询的事实映射为收银台回执。 */
@RestController
final class RedemptionHttpController implements RedemptionController {

    /** 核销号列可保存的 UTF-8 字节上限。 */
    private static final int MAX_REQUEST_NO_BYTES = 128;

    /** 通过核销专用池执行提交和查询。 */
    private final RedemptionService redemptions;

    /**
     * 接入核销事务和原号查询服务。
     *
     * @param redemptions 核销业务入口
     */
    RedemptionHttpController(RedemptionService redemptions) {
        this.redemptions = redemptions;
    }

    /**
     * 校验核销号后转交商家身份、券号和服务端到达时刻，返回已确认成功的回执。
     *
     * @param merchantId 认证服务绑定的商家
     * @param arrivedAt HTTP 入口读取的本次到达时刻
     * @param request 核销号和券号
     * @return 首次提交成功或按原号查回时的原回执
     * @throws ApiProblemException 原号无效、业务拒绝或结果待确认
     */
    @Override
    public ResponseEntity<RedemptionReceipt> redeem(long merchantId, Instant arrivedAt, RedeemRequest request) {
        checkRequestNo(request.requestNo());
        return switch (redemptions.redeem(new RedeemCouponCommand(merchantId, request.couponId(), request.requestNo(),
                arrivedAt))) {
            case Succeeded success -> ResponseEntity.ok(success.receipt());
            case Problem problem -> throw asHttpProblem(problem);
        };
    }

    /**
     * 只读本商家原号，返回按原时刻保存的成功回执，查询答复每次都从主库确认。
     *
     * @param merchantId 认证服务绑定的商家
     * @param requestNo 收银台提供的原核销号
     * @return 已提交回执和禁止缓存响应的头
     * @throws ApiProblemException 原号无效、暂未查到该商家的成功记录或主库不可读
     */
    @Override
    public ResponseEntity<RedemptionReceipt> find(long merchantId, String requestNo) {
        checkRequestNo(requestNo);
        try {
            var receipt = redemptions.findForMerchant(merchantId, requestNo).orElseThrow(
                    () -> new ApiProblemException(HttpStatus.NOT_FOUND, ApiProblem.Code.REDEMPTION_NOT_FOUND));
            return ResponseEntity.ok().cacheControl(CacheControl.noStore()).body(receipt);
        } catch (ResultUnavailableException failure) {
            throw new ApiProblemException(HttpStatus.SERVICE_UNAVAILABLE, ApiProblem.Code.TEMPORARILY_UNAVAILABLE);
        }
    }

    /**
     * 按 POST 与 GET 共用的规则确认核销号能原样保存在主库二进制列。
     *
     * @param requestNo 商家原样传来的核销号
     * @throws ApiProblemException 核销号空白、编码无效或超过 UTF-8 字节上限
     */
    private static void checkRequestNo(String requestNo) {
        if (requestNo.isBlank() || !StandardCharsets.UTF_8.newEncoder().canEncode(requestNo)
                || requestNo.getBytes(StandardCharsets.UTF_8).length > MAX_REQUEST_NO_BYTES) {
            throw new ApiProblemException(HttpStatus.BAD_REQUEST, ApiProblem.Code.INVALID_REQUEST);
        }
    }

    /**
     * 将已确认的业务拒绝、临时不可用和提交未知映射为对外错误体所需的状态与代码。
     *
     * @param problem 核销服务给出的失败原因
     * @return HTTP 答复依据
     */
    private static ApiProblemException asHttpProblem(Problem problem) {
        HttpStatus status = switch (problem) {
            case INVALID_COUPON -> HttpStatus.NOT_FOUND;
            case UNAVAILABLE, OUTCOME_UNKNOWN -> HttpStatus.SERVICE_UNAVAILABLE;
            default -> HttpStatus.CONFLICT;
        };
        ApiProblem.Code code = problem == Problem.UNAVAILABLE ? ApiProblem.Code.TEMPORARILY_UNAVAILABLE
                : ApiProblem.Code.valueOf(problem.name());
        return new ApiProblemException(status, code);
    }

    /**
     * 核销的认证、业务或主库故障均用相同 JSON 错误体，查询错误须禁止缓存。
     *
     * @param problem 当前调用可公开的状态及原因
     * @return 不含数据库技术细节的答复
     */
    @ExceptionHandler(ApiProblemException.class)
    ResponseEntity<ApiProblem> replyProblem(ApiProblemException problem) {
        var response = ResponseEntity.status(problem.status()).cacheControl(CacheControl.noStore());
        if (problem.status() == HttpStatus.UNAUTHORIZED) {
            response.header(HttpHeaders.WWW_AUTHENTICATE, "Bearer");
        }
        return response.body(new ApiProblem(problem.code(), null));
    }

    /**
     * 正文结构不符或缺失查询参数时回复统一格式错误。
     *
     * @return HTTP 400 和公开错误码
     */
    @ExceptionHandler({ HttpMessageNotReadableException.class, MissingServletRequestParameterException.class })
    ResponseEntity<ApiProblem> replyInvalidRequest() {
        return replyProblem(new ApiProblemException(HttpStatus.BAD_REQUEST, ApiProblem.Code.INVALID_REQUEST));
    }

    /**
     * 将服务端已记录的内部故障映射为核销的统一 500 答复。
     *
     * @return 不含内部故障细节的 500 答复
     */
    @ExceptionHandler(IllegalStateException.class)
    ResponseEntity<ApiProblem> replyInternalError() {
        return replyProblem(new ApiProblemException(HttpStatus.INTERNAL_SERVER_ERROR, ApiProblem.Code.INTERNAL_ERROR));
    }
}
