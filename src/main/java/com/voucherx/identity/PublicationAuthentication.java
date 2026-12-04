package com.voucherx.identity;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;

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

    /** 从当前环境已启用的凭据建立的只读索引，键为令牌 UTF-8 字节的 SHA-256 摘要。 */
    private final Map<String, Credential> byDigest;
    /** 记录受保护入口查找凭据的用时。 */
    private final Timer tokenLookup;

    /**
     * 启动时为当前环境启用的令牌各计算一次摘要并绑定身份，随后由所有请求共享只读索引。
     *
     * @param credentials 开发或测试环境中启用的令牌和角色绑定
     * @param tokenLookup 记录身份查找成功和失败的用时
     * @throws IllegalArgumentException 两条凭据的令牌摘要相同
     */
    PublicationAuthentication(List<Credential> credentials, Timer tokenLookup) {
        var index = HashMap.<String, Credential>newHashMap(credentials.size());
        MessageDigest digest = sha256();
        for (Credential credential : credentials) {
            byte[] token = credential.token().getBytes(StandardCharsets.UTF_8);
            if (index.putIfAbsent(digestKey(digest, token), credential) != null) {
                throw new IllegalArgumentException("开发凭据的令牌摘要必须唯一");
            }
        }
        this.byDigest = Map.copyOf(index);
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
     * 按令牌摘要定位候选凭据，再核对原始字节并返回服务端绑定的身份。
     *
     * @param authorization 当前请求的 Authorization 头，可为空
     * @param entry 已采样抢券的计时记录，其他入口为空
     * @return 与有效令牌绑定的服务端身份
     * @throws ApiProblemException 凭据缺失、格式错误或没有匹配的身份
     */
    private Credential authenticate(String authorization, ClaimEntryProbe entry) {
        if (authorization != null && authorization.regionMatches(true, 0, BEARER, 0, BEARER.length())) {
            if (entry != null) {
                entry.startLookup();
            }
            byte[] supplied = authorization.substring(BEARER.length()).getBytes(StandardCharsets.UTF_8);
            Credential candidate = byDigest.get(digestKey(sha256(), supplied));
            boolean matches = candidate != null
                    && MessageDigest.isEqual(candidate.token().getBytes(StandardCharsets.UTF_8), supplied);
            if (entry != null) {
                entry.endLookup(candidate != null, matches ? candidate.userId() : null);
            }
            if (matches) {
                return candidate;
            }
        }
        throw new ApiProblemException(HttpStatus.UNAUTHORIZED, ApiProblem.Code.UNAUTHENTICATED);
    }

    /**
     * 创建本次索引构建或请求专用的摘要计算器。
     * @return 使用 SHA-256 的独立计算器
     * @throws IllegalStateException 当前 Java 运行时缺少 SHA-256 实现
     */
    private static MessageDigest sha256() {
        try {
            return MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException missing) {
            throw new IllegalStateException("当前 Java 运行时缺少 SHA-256", missing);
        }
    }

    /**
     * 将令牌转换成启动建表和请求查表共用的固定长度键。
     * @param digest 当前调用方独占的摘要计算器，每次 digest 后可重新使用
     * @param token 本次令牌的 UTF-8 字节
     * @return 摘要的十六进制字符串
     */
    private static String digestKey(MessageDigest digest, byte[] token) {
        return HexFormat.of().formatHex(digest.digest(token));
    }
}
