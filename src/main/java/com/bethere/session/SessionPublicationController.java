package com.bethere.session;

import java.nio.charset.StandardCharsets;
import java.time.Instant;

import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.http.converter.HttpMessageNotReadableException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestController;

import com.bethere.session.PublishSessionResult.Problem;
import com.bethere.session.PublishSessionResult.Published;
import com.bethere.http.ApiProblem;
import com.bethere.http.ApiProblemException;

/**
 * 将可信主办方和发布请求交给事务服务，按已确认的发布结果生成 JSON 答复。
 */
@RestController
@EnableConfigurationProperties(PublicationInventorySettings.class)
final class SessionPublicationController implements SessionController {

    /** 主办方原发布号支持的最大 UTF-8 字节数。 */
    private static final int MAX_PUBLISH_REQUEST_BYTES = 128;

    /** 用于省略桶数的新场次的分桶配置。 */
    private final PublicationInventorySettings inventory;

    /** 负责写入、重放及故障裁决的发布服务。 */
    private final SessionPublicationService publications;

    /**
     * 注册发布接口并接入普通池事务服务。
     *
     * @param inventory 发布时采用的配置默认桶数
     * @param publications 执行发布事务的业务服务
     */
    SessionPublicationController(SessionPublicationService publications, PublicationInventorySettings inventory) {
        this.inventory = inventory;
        this.publications = publications;
    }

    /**
     * 校验原号并补齐默认桶数。只有已提交首发或查回已提交的原场次才返回场次号。
     *
     * @param organizerId 认证得到的主办方编号
     * @param arrivedAt 进入应用时捕获的请求时刻
     * @param request 已按 JSON 字段类型绑定的发布正文
     * @return 首次发布为 201，查回原场次为 200
     * @throws ApiProblemException 原号无效、场次配置不符、原号冲突或主库结果未能确认
     */
    @Override
    public ResponseEntity<Published> publish(long organizerId, Instant arrivedAt, PublishRequest request) {
        checkRequestNo(request.publishRequestNo());
        int bucketCount = inventory.resolve(request.totalQuantity(), request.bucketCount());
        var configuration = new SessionConfiguration(request.name(), request.priceCents(), request.totalQuantity(),
                bucketCount, request.saleWindow(), request.admissionWindow());
        var command = new PublishSessionCommand(organizerId, request.publishRequestNo(), configuration, arrivedAt,
                request.bucketCount() == null);
        return switch (publications.publish(command)) {
            case Published published -> ResponseEntity
                    .status(published.firstPublication() ? HttpStatus.CREATED : HttpStatus.OK)
                    .body(published);
            case Problem problem -> throw httpProblem(problem);
        };
    }

    /**
     * 保留发布号原字符串，并检查进入二进制唯一索引所需的 UTF-8 长度。
     *
     * @param requestNo 主办方首次发送前保存的原发布号
     * @throws ApiProblemException 发布号为空白、含无效字符或超出字节上限
     */
    private void checkRequestNo(String requestNo) {
        if (requestNo.isBlank() || !StandardCharsets.UTF_8.newEncoder().canEncode(requestNo)
                || requestNo.getBytes(StandardCharsets.UTF_8).length > MAX_PUBLISH_REQUEST_BYTES) {
            throw new ApiProblemException(HttpStatus.BAD_REQUEST, ApiProblem.Code.INVALID_REQUEST);
        }
    }

    /**
     * 将事务服务确认的拒绝或待确认原因映射为公开状态。
     *
     * @param problem 不含成功结果的发布服务答复
     * @return 带公开状态和错误码的 HTTP 问题
     */
    private ApiProblemException httpProblem(Problem problem) {
        return switch (problem) {
            case INVALID_CONFIGURATION ->
                new ApiProblemException(HttpStatus.UNPROCESSABLE_CONTENT, ApiProblem.Code.INVALID_CONFIGURATION);
            case REQUEST_CONFLICT -> new ApiProblemException(HttpStatus.CONFLICT, ApiProblem.Code.REQUEST_CONFLICT);
            case UNAVAILABLE ->
                new ApiProblemException(HttpStatus.SERVICE_UNAVAILABLE, ApiProblem.Code.TEMPORARILY_UNAVAILABLE);
            case OUTCOME_UNKNOWN ->
                new ApiProblemException(HttpStatus.SERVICE_UNAVAILABLE, ApiProblem.Code.OUTCOME_UNKNOWN);
        };
    }

    /**
     * 将认证拒绝、输入拒绝或服务结果写成发布接口的统一错误体。
     *
     * @param problem 携带公开状态和业务码的问题
     * @return 只公开当前请求所需信息的错误答复
     */
    @ExceptionHandler(ApiProblemException.class)
    ResponseEntity<ApiProblem> replyProblem(ApiProblemException problem) {
        ResponseEntity.BodyBuilder response = ResponseEntity.status(problem.status());
        if (problem.status() == HttpStatus.UNAUTHORIZED) {
            response.header(HttpHeaders.WWW_AUTHENTICATE, "Bearer");
        }
        return response.body(new ApiProblem(problem.code(), null));
    }

    /**
     * 将 JSON 解析和结构绑定错误回复为无效请求。
     *
     * @return 不携带解析诊断详情的 400 答复
     */
    @ExceptionHandler(HttpMessageNotReadableException.class)
    ResponseEntity<ApiProblem> replyInvalidRequest() {
        return ResponseEntity.badRequest().body(new ApiProblem(ApiProblem.Code.INVALID_REQUEST, null));
    }

    /**
     * 将发布事务在回滚后报告的内部错误转换为公开答复。发布服务已记录技术原因。
     *
     * @return 不携带 SQL 或持久化细节的 500 答复
     */
    @ExceptionHandler(IllegalStateException.class)
    ResponseEntity<ApiProblem> replyInternalError() {
        return ResponseEntity.internalServerError().body(new ApiProblem(ApiProblem.Code.INTERNAL_ERROR, null));
    }
}
