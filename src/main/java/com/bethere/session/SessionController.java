package com.bethere.session;

import java.time.Instant;

import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestAttribute;
import org.springframework.web.bind.annotation.RequestBody;

import com.bethere.http.RequestArrivalFilter;
import com.bethere.identity.AuthenticatedOrganizer;

import tools.jackson.databind.annotation.JsonDeserialize;

/**
 * 主办方发布场次的 HTTP 契约。认证层校验凭据后提供绑定的主办方编号。缺少或无效凭据返回 401，普通用户返回 403。各入口的错误体统一为 {@link com.bethere.http.ApiProblem}。
 */
public interface SessionController extends AuthenticatedOrganizer {

    /**
     * 接收一次发布。场次与库存桶提交后即可回复，入口准备按场次状态接续。同主办方同号同配置查回原场次，同主办方同号换配置返回 409。格式错误返回 400，配置无效返回 422。
     * <p>首次发布须在售票截止前到达。已提交的发布在截止后仍可按原号查回。临时依赖故障和提交结果未知分别返回对应的 503 错误码，主办方均可用原号与原配置重提。内部错误且已确认回滚返回 500。
     *
     * @param organizerId 认证层写入的请求属性，对应发布场次的主办方
     * @param arrivedAt 服务端记录的本次请求到达时刻，用于首次发布的截止判断
     * @param request 主办方提供的原号与完整发布配置
     * @return 首次提交返回 201 和场次号，重放返回 200 和同一场次号
     */
    @PostMapping(path = "/api/organizer/sessions", consumes = MediaType.APPLICATION_JSON_VALUE, produces = MediaType.APPLICATION_JSON_VALUE)
    ResponseEntity<PublishSessionResult.Published> publish(@RequestAttribute(ORGANIZER_ID) long organizerId,
            @RequestAttribute(RequestArrivalFilter.ARRIVED_AT) Instant arrivedAt, @RequestBody PublishRequest request);

    /**
     * 发布请求的 JSON 正文。两个窗口都含开始、不含结束。售票截止不晚于入场截止。主办方身份由服务端提供。
     *
     * @param publishRequestNo 主办方保存的非空白原号，最多 128 个 UTF-8 字节，区分大小写，同一次发布重试沿用
     * @param name 非空白场次名称，最多 128 个 Unicode 码点
     * @param priceCents 每张票的正整数票价，单位为分
     * @param totalQuantity 场次总发行量，至少一张
     * @param bucketCount 省略时取默认桶数与总票额的较小值，显式正整数不得超过配置上限及总票额
     * @param saleWindow 售票起止时刻，JSON 中使用含时区的 ISO 8601 时间
     * @param admissionWindow 入场起止时刻，与售票窗口使用相同时间格式
     */
    @JsonDeserialize(using = PublishRequestDeserializer.class)
    public record PublishRequest(String publishRequestNo, String name, long priceCents, long totalQuantity,
            Integer bucketCount, TimeWindow saleWindow, TimeWindow admissionWindow) {
    }
}
