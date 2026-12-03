package com.voucherx.identity;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.List;

import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.web.method.HandlerMethod;
import org.springframework.web.servlet.HandlerInterceptor;

import com.voucherx.activity.ActivityController;
import com.voucherx.claim.ClaimController;
import com.voucherx.common.ClaimEntryProbe;
import com.voucherx.http.ApiProblem;
import com.voucherx.http.ApiProblemException;
import com.voucherx.identity.DevelopmentCredentials.Credential;
import com.voucherx.identity.DevelopmentCredentials.Role;
import com.voucherx.redemption.RedemptionController;

import io.micrometer.core.instrument.Timer;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;

/**
 * 在发布、抢券和核销入口读取正文前，根据已启用的开发凭据绑定可信身份。
 */
final class PublicationAuthentication implements HandlerInterceptor {

    /** Authorization 请求头中的 Bearer 方案前缀。 */
    private static final String BEARER = "Bearer ";

    /** 当前环境允许使用的服务端凭据列表。 */
    private final List<Credential> credentials;
    /** 记录受保护入口查找凭据的用时。 */
    private final Timer tokenLookup;

    /**
     * 保存当前环境允许认证的凭据。列表为空时发布入口会要求有效认证。
     *
     * @param credentials 开发或测试环境中启用的令牌和角色绑定
     * @param tokenLookup 记录身份查找成功和失败的用时
     */
    PublicationAuthentication(List<Credential> credentials, Timer tokenLookup) {
        this.credentials = credentials;
        this.tokenLookup = tokenLookup;
    }

    /**
     * 识别发布、抢券和核销入口，记录查找耗时并绑定操作要求的身份。
     *
     * @param request 当前 HTTP 请求
     * @param response 当前 HTTP 响应
     * @param handler Spring MVC 路由匹配的处理器
     * @return 当前请求可以继续时为真
     * @throws ApiProblemException 受保护请求缺少凭据，或凭据没有绑定所需角色及身份
     */
    @Override
    public boolean preHandle(HttpServletRequest request, HttpServletResponse response, Object handler) {
        if (!(handler instanceof HandlerMethod method)) {
            return true;
        }
        boolean merchantOperation = ActivityController.class.isAssignableFrom(method.getBeanType())
                || RedemptionController.class.isAssignableFrom(method.getBeanType());
        boolean claim = ClaimController.class.isAssignableFrom(method.getBeanType());
        if (!merchantOperation && !claim) {
            return true;
        }
        ClaimEntryProbe entry = claim ? (ClaimEntryProbe) request.getAttribute(ClaimEntryProbe.class.getName()) : null;
        Credential credential = tokenLookup
                .record(() -> authenticate(request.getHeader(HttpHeaders.AUTHORIZATION), entry));
        if (merchantOperation && credential.role() == Role.MERCHANT) {
            request.setAttribute(ActivityController.MERCHANT_ID, credential.merchantId());
        } else if (claim && credential.role() == Role.USER && credential.userId() != null) {
            request.setAttribute(ClaimController.USER_ID, credential.userId());
        } else {
            throw new ApiProblemException(HttpStatus.FORBIDDEN, ApiProblem.Code.FORBIDDEN);
        }
        return true;
    }

    /**
     * 将 Authorization 中的令牌与当前环境已启用的凭据逐一核对。
     *
     * @param authorization 当前请求的 Authorization 头，可为空
     * @param entry 已采样抢券的计时记录，其他入口为空
     * @return 与有效令牌绑定的服务端身份
     * @throws ApiProblemException 凭据缺失、格式错误或没有匹配的身份
     */
    private Credential authenticate(String authorization, ClaimEntryProbe entry) {
        if (authorization != null && authorization.regionMatches(true, 0, BEARER, 0, BEARER.length())) {
            byte[] supplied = authorization.substring(BEARER.length()).getBytes(StandardCharsets.UTF_8);
            var items = credentials.listIterator();
            if (entry != null) {
                entry.startScan();
            }
            try {
                while (items.hasNext()) {
                    Credential credential = items.next();
                    if (MessageDigest.isEqual(credential.token().getBytes(StandardCharsets.UTF_8), supplied)) {
                        return credential;
                    }
                }
            } finally {
                if (entry != null) {
                    entry.endScan(items.nextIndex());
                }
            }
        }
        throw new ApiProblemException(HttpStatus.UNAUTHORIZED, ApiProblem.Code.UNAUTHENTICATED);
    }
}
