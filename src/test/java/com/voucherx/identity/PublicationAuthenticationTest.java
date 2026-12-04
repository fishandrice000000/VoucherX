package com.voucherx.identity;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.mock;

import java.time.Instant;
import java.util.List;

import org.junit.jupiter.api.Test;
import org.springframework.http.HttpStatus;
import org.springframework.mock.env.MockEnvironment;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;
import org.springframework.web.method.HandlerMethod;

import com.voucherx.claim.ClaimController;
import com.voucherx.http.ApiProblemException;
import com.voucherx.identity.DevelopmentCredentials.Credential;
import com.voucherx.identity.DevelopmentCredentials.Role;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;

/** 通过 MVC 拦截器检查开发凭据索引的令牌、角色与环境边界。 */
final class PublicationAuthenticationTest {
    /** 创建身份索引验证用例。 */
    PublicationAuthenticationTest() {
    }

    /**
     * 用相似令牌区分账号，检查缺失、未命中、角色不符、重复配置以及开发环境关闭的结果。
     * @throws Exception 找不到抢券方法或模拟请求执行失败
     */
    @Test
    void bindsOnlyExactTokensFromEnabledProfiles() throws Exception {
        var credentials = new DevelopmentCredentials(List.of(new Credential("用户-Aa", Role.USER, null, 1L),
                new Credential("用户-BB", Role.USER, null, 2L), new Credential("商家", Role.MERCHANT, 1L, null)));
        var config = new PublicationAuthenticationConfig();
        var environment = new MockEnvironment();
        environment.setActiveProfiles("dev");
        var meter = new SimpleMeterRegistry();
        var auth = config.publicationAuthentication(credentials, environment, meter);
        var handler = new HandlerMethod(mock(ClaimController.class),
                ClaimController.class.getMethod("submit", long.class, long.class, Instant.class,
                        ClaimController.SubmitRequest.class));
        var response = new MockHttpServletResponse();
        var request = new MockHttpServletRequest();
        request.addHeader("Authorization", "bEaReR 用户-BB");
        assertTrue(auth.preHandle(request, response, handler));
        assertEquals(2L, request.getAttribute(ClaimController.USER_ID));
        for (String value : new String[] { null, "Basic 用户-BB", "Bearer 用户-bb", "Bearer 用户-BB " }) {
            var invalid = new MockHttpServletRequest();
            if (value != null) {
                invalid.addHeader("Authorization", value);
            }
            assertEquals(HttpStatus.UNAUTHORIZED, assertThrows(ApiProblemException.class,
                    () -> auth.preHandle(invalid, response, handler)).status());
        }
        var merchant = new MockHttpServletRequest();
        merchant.addHeader("Authorization", "Bearer 商家");
        assertEquals(HttpStatus.FORBIDDEN, assertThrows(ApiProblemException.class,
                () -> auth.preHandle(merchant, response, handler)).status());
        var disabled = config.publicationAuthentication(credentials, new MockEnvironment(), meter);
        assertEquals(HttpStatus.UNAUTHORIZED, assertThrows(ApiProblemException.class,
                () -> disabled.preHandle(request, response, handler)).status());
        var existing = credentials.credentials().getFirst();
        assertThrows(IllegalArgumentException.class, () -> new DevelopmentCredentials(List.of(existing, existing)));
    }
}
