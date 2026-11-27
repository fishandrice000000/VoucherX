package com.voucherx.identity;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.List;

import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.web.method.HandlerMethod;
import org.springframework.web.servlet.HandlerInterceptor;

import com.voucherx.activity.ActivityController;
import com.voucherx.http.ApiProblem;
import com.voucherx.http.ApiProblemException;
import com.voucherx.identity.DevelopmentCredentials.Credential;
import com.voucherx.identity.DevelopmentCredentials.Role;

import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;

/**
 * 在发布 Controller 读取正文前，根据已启用的开发凭据绑定可信商家编号。
 */
final class PublicationAuthentication implements HandlerInterceptor {

    /** Authorization 请求头中的 Bearer 方案前缀。 */
    private static final String BEARER = "Bearer ";

    /** 当前环境允许使用的服务端凭据列表。 */
    private final List<Credential> credentials;

    /**
     * 保存当前环境允许认证的凭据。列表为空时发布入口会要求有效认证。
     *
     * @param credentials 开发或测试环境中启用的令牌和角色绑定
     */
    PublicationAuthentication(List<Credential> credentials) {
        this.credentials = credentials;
    }

    /**
     * 只检查匹配活动发布契约的请求。有效商家凭据在服务端写入请求属性，普通用户得到禁止答复。
     *
     * @param request 当前 HTTP 请求
     * @param response 当前 HTTP 响应
     * @param handler Spring MVC 路由匹配的处理器
     * @return 当前请求可以继续时为真
     * @throws ApiProblemException 发布请求缺少有效凭据或已认证用户无商家发布权限
     */
    @Override
    public boolean preHandle(HttpServletRequest request, HttpServletResponse response, Object handler) {
        if (!(handler instanceof HandlerMethod method)
                || !ActivityController.class.isAssignableFrom(method.getBeanType())) {
            return true;
        }
        Credential credential = authenticate(request.getHeader(HttpHeaders.AUTHORIZATION));
        if (credential.role() != Role.MERCHANT) {
            throw new ApiProblemException(HttpStatus.FORBIDDEN, ApiProblem.Code.FORBIDDEN);
        }
        request.setAttribute(ActivityController.MERCHANT_ID, credential.merchantId());
        return true;
    }

    /**
     * 将 Authorization 中的令牌与当前环境已启用的凭据逐一核对。
     *
     * @param authorization 当前请求的 Authorization 头，可为空
     * @return 与有效令牌绑定的服务端身份
     * @throws ApiProblemException 凭据缺失、格式错误或没有匹配的身份
     */
    private Credential authenticate(String authorization) {
        if (authorization != null && authorization.regionMatches(true, 0, BEARER, 0, BEARER.length())) {
            byte[] supplied = authorization.substring(BEARER.length()).getBytes(StandardCharsets.UTF_8);
            for (Credential credential : credentials) {
                if (MessageDigest.isEqual(credential.token().getBytes(StandardCharsets.UTF_8), supplied)) {
                    return credential;
                }
            }
        }
        throw new ApiProblemException(HttpStatus.UNAUTHORIZED, ApiProblem.Code.UNAUTHENTICATED);
    }
}
