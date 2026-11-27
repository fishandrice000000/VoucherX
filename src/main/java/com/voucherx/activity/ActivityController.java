package com.voucherx.activity;

import java.time.Instant;

import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestAttribute;
import org.springframework.web.bind.annotation.RequestBody;

import com.voucherx.http.RequestArrivalFilter;

import tools.jackson.databind.annotation.JsonDeserialize;

/**
 * 商家发布活动的 HTTP 契约。认证层校验凭据后提供绑定的商家编号。缺少或无效凭据返回 401，普通用户返回 403。各入口的错误体统一为 {@link com.voucherx.http.ApiProblem}。
 */
public interface ActivityController {

    /** 认证层写入可信商家编号的请求属性。 */
    String MERCHANT_ID = "voucherx.merchantId";

    /**
     * 接收一次发布。活动与库存桶提交后即可回复，入口准备按活动状态接续。同商家同号同配置查回原活动，同商家同号换配置返回 409。格式错误返回 400，配置无效返回 422。
     * <p>首次发布须在领取截止前到达。已提交的发布在截止后仍可按原号查回。临时依赖故障和提交结果未知分别返回对应的 503 错误码，商家均可用原号与原配置重提。内部错误且已确认回滚返回 500。
     *
     * @param merchantId 认证层写入的请求属性，对应发券商家
     * @param arrivedAt 服务端记录的本次请求到达时刻，用于首次发布的截止判断
     * @param request 商家提供的原号与完整发布配置
     * @return 首次提交返回 201 和活动号，重放返回 200 和同一活动号
     */
    @PostMapping(path = "/api/merchant/activities", consumes = MediaType.APPLICATION_JSON_VALUE, produces = MediaType.APPLICATION_JSON_VALUE)
    ResponseEntity<PublishActivityResult.Published> publish(@RequestAttribute(MERCHANT_ID) long merchantId,
            @RequestAttribute(RequestArrivalFilter.ARRIVED_AT) Instant arrivedAt, @RequestBody PublishRequest request);

    /**
     * 发布请求的 JSON 正文。两个窗口都含开始、不含结束。领取截止不晚于用券截止。商家身份由服务端提供。
     *
     * @param publishRequestNo 商家保存的非空白原号，最多 128 个 UTF-8 字节，区分大小写，同一次发布重试沿用
     * @param name 非空白活动名称，最多 128 个 Unicode 码点
     * @param faceValueCents 每张券的正整数面额，单位为分
     * @param totalQuantity 活动总发行量，至少一张
     * @param bucketCount 省略或为空时使用一桶，显式值至少为一，最多 256 且不超过总发行量
     * @param claimWindow 领取起止时刻，JSON 中使用含时区的 ISO 8601 时间
     * @param useWindow 使用起止时刻，与领取窗口使用相同时间格式
     */
    @JsonDeserialize(using = PublishRequestDeserializer.class)
    public record PublishRequest(String publishRequestNo, String name, long faceValueCents, long totalQuantity,
            Integer bucketCount, TimeWindow claimWindow, TimeWindow useWindow) {
    }
}
