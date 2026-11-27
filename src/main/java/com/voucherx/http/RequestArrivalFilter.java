package com.voucherx.http;

import java.io.IOException;
import java.time.Clock;

import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.stereotype.Component;
import org.springframework.web.filter.OncePerRequestFilter;

import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;

/**
 * 在请求进入应用时记录一次服务端时刻，发布、抢券和核销的时间判定沿用该值。
 */
@Component
@Order(Ordered.HIGHEST_PRECEDENCE)
public final class RequestArrivalFilter extends OncePerRequestFilter {

    /** 业务入口读取到达时刻的请求属性。 */
    public static final String ARRIVED_AT = "voucherx.arrivedAt";

    /** 记录入口时刻所用的服务端时钟。 */
    private final Clock clock;

    /**
     * 接入服务端时钟，测试可提供固定时刻。
     *
     * @param clock 读取应用当前时刻的时钟
     */
    public RequestArrivalFilter(Clock clock) {
        this.clock = clock;
    }

    /**
     * 在调用后续过滤器和解析正文前写入到达时刻。
     *
     * @param request 本次进入的 HTTP 请求
     * @param response 后续处理可写入的 HTTP 响应
     * @param chain 保存时刻后继续执行的过滤器链
     * @throws ServletException 后续过滤器或应用无法完成请求
     * @throws IOException 后续处理发生请求或响应读写失败
     */
    @Override
    protected void doFilterInternal(HttpServletRequest request, HttpServletResponse response, FilterChain chain)
            throws ServletException, IOException {
        request.setAttribute(ARRIVED_AT, clock.instant());
        chain.doFilter(request, response);
    }
}
