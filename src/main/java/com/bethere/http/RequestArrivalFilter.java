package com.bethere.http;

import java.io.IOException;
import java.time.Clock;
import java.time.Instant;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.stereotype.Component;
import org.springframework.web.filter.OncePerRequestFilter;

import com.bethere.common.PurchaseEntryProbe;
import io.opentelemetry.context.Scope;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;

/**
 * 在请求进入应用时记录一次服务端时刻，发布、购票和验票的时间判定沿用该值。
 */
@Component
@Order(Ordered.HIGHEST_PRECEDENCE)
public final class RequestArrivalFilter extends OncePerRequestFilter {
    /** 本场显式开启才注入的隔离实验探针。 */
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private com.bethere.eval.ExperimentProbe experiment;

    /** 业务入口读取到达时刻的请求属性。 */
    public static final String ARRIVED_AT = "bethere.arrivedAt";

    /** 记录入口时刻所用的服务端时钟。 */
    private final Clock clock;

    /** 评测进程是否为已采样的购票 POST 记录逐笔耗时。 */
    @Value("${bethere.observation.purchase-entry-details:false}")
    private boolean purchaseEntryDetails;

    /**
     * 接入服务端时钟，测试可提供固定时刻。
     *
     * @param clock 读取应用当前时刻的时钟
     */
    public RequestArrivalFilter(Clock clock) {
        this.clock = clock;
    }

    /** 异步响应在恢复分派后才能记录最终状态。
     * @return 需要再次进入此过滤器以结束原动作的观测时返回假
     */
    @Override
    protected boolean shouldNotFilterAsyncDispatch() {
        return experiment == null;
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
        String actionId = request.getHeader("X-BeThere-Action-Id");
        if (isAsyncDispatch(request)) {
            try {
                chain.doFilter(request, response);
            } finally {
                if (experiment != null && actionId != null && request.getRequestURI().startsWith("/api/")
                        && !request.isAsyncStarted()) {
                    experiment.event("http_finished", "actionId", actionId, "method", request.getMethod(),
                            "path", request.getRequestURI(), "status", response.getStatus());
                }
            }
            return;
        }
        Instant arrived = clock.instant();
        request.setAttribute(ARRIVED_AT, arrived);
        response.setHeader("X-BeThere-Received-At", arrived.toString());
        if (experiment != null && actionId != null && request.getRequestURI().startsWith("/api/")) {
            experiment.arrived(actionId, "1".equals(request.getHeader("X-BeThere-Repeat")),
                    request.getMethod(), request.getRequestURI());
            try {
                filterEntry(request, response, chain, arrived);
            } finally {
                experiment.finished(response.getStatus(), request.getMethod(), request.getRequestURI(),
                        request.isAsyncStarted());
            }
        } else {
            filterEntry(request, response, chain, arrived);
        }
    }

    /**
     * 在已有到达时刻上继续采样和实际业务处理。
     * @param request 当前请求
     * @param response 当前响应
     * @param chain 后续处理链
     * @param arrived 入口到达时刻
     * @throws IOException 读写失败
     * @throws ServletException 后续处理失败
     */
    private void filterEntry(HttpServletRequest request, HttpServletResponse response, FilterChain chain,
            Instant arrived) throws IOException, ServletException {
        if (purchaseEntryDetails && "POST".equals(request.getMethod())
                && request.getRequestURI().endsWith("/purchase-requests")) {
            PurchaseEntryProbe entry = PurchaseEntryProbe.sampled(arrived);
            if (entry != null) {
                request.setAttribute(PurchaseEntryProbe.class.getName(), entry);
                try (Scope ignored = entry.attach()) {
                    try {
                        chain.doFilter(request, response);
                    } finally {
                        entry.finish();
                    }
                }
                return;
            }
        }
        chain.doFilter(request, response);
    }
}
