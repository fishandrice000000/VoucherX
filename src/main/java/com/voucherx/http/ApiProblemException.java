package com.voucherx.http;

import java.io.Serial;

import org.springframework.http.HttpStatus;

/**
 * 将入口校验或业务拒绝交给 HTTP 层转为统一错误体，携带公开状态和错误码。
 */
public final class ApiProblemException extends RuntimeException {

    /** 该异常类型的序列版本。 */
    @Serial
    private static final long serialVersionUID = 1L;

    /** 对外返回的 HTTP 状态。 */
    private final HttpStatus status;

    /** 调用方用于决定重试或修正请求的业务码。 */
    private final ApiProblem.Code code;

    /**
     * 创建一个能直接答复给客户端的问题。
     *
     * @param status HTTP 状态
     * @param code 公开错误码
     */
    public ApiProblemException(HttpStatus status, ApiProblem.Code code) {
        super(code.name());
        this.status = status;
        this.code = code;
    }

    /**
     * 取得约定的响应状态。
     *
     * @return 该问题的 HTTP 状态
     */
    public HttpStatus status() {
        return status;
    }

    /**
     * 取得约定的公开错误码。
     *
     * @return 该问题的业务码
     */
    public ApiProblem.Code code() {
        return code;
    }
}
