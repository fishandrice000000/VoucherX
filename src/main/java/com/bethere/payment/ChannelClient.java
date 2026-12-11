package com.bethere.payment;

import static com.bethere.payment.ChannelProtocol.*;
import java.io.IOException;
import java.net.http.HttpTimeoutException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import io.micrometer.core.instrument.MeterRegistry;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.net.URI;
import java.net.http.*;
import org.slf4j.*;
import org.springframework.stereotype.Component;
import org.springframework.web.util.UriComponentsBuilder;
import tools.jackson.databind.ObjectMapper;

/** 在平台本地事务结束后发出具有整次时限的渠道 HTTP 请求。 */
@Component
class ChannelClient {
    /** 本场显式开启才注入的隔离实验探针。 */
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private com.bethere.eval.ExperimentProbe experiment;

    /** 原号关联日志。 */
    private static final Logger LOG = LoggerFactory.getLogger(ChannelClient.class);
    /** 渠道地址和时限。 */
    private final PaymentSettings settings;
    /** HTTP 连接复用客户端。 */
    private final HttpClient client;
    /** 与平台回调相同的协议编解码。 */
    private final ObjectMapper json;
    /** 分操作记录完整传输的实际结果和本地延期。 */
    private final MeterRegistry meters;

    /** 设置建连预算。
     * @param settings 平台支付配置
     * @param json JSON 编解码器
     * @param meters 渠道调用指标
     */
    ChannelClient(PaymentSettings settings, ObjectMapper json, MeterRegistry meters) {
        this.settings = settings;
        this.json = json;
        this.meters = meters;
        client = HttpClient.newBuilder().connectTimeout(settings.http().connectTimeout()).build();
    }

    /** 核实部署是否给出了可调用的渠道地址。
     * @return 已配置渠道目的地时为真
     */
    boolean configured() {
        return settings.channelBaseUrl() != null;
    }

    /** 调用渠道并读取资金事实，通信中断的结果保留为未知。
     * @param p 支付单号
     * @param body 请求体，查单时为空
     * @param suffix 支付号之后的动作路径段
     * @return 渠道提交的事实，查无原单时为空
     * @throws IOException 网络失联、超时或收到无法核实的回执
     */
    Statement call(String p, Object body, String... suffix) throws IOException {
        if (settings.channelBaseUrl() == null) {
            throw new IOException("bethere.payment.channel-base-url 未配置");
        }
        // Tomcat 会拒绝含编码斜线的路径，特殊原号用显式编码头还原，同一尝试始终按原始 UTF-8 字节入库。
        boolean encoded = suffix.length == 2 && "attempts".equals(suffix[0]) && !suffix[1].matches("[A-Za-z0-9_-]+");
        if (encoded) {
            suffix = new String[] { "attempts", Base64.getUrlEncoder().withoutPadding()
                    .encodeToString(suffix[1].getBytes(StandardCharsets.UTF_8)) };
        }
        URI uri = UriComponentsBuilder.fromUri(settings.channelBaseUrl()).pathSegment("payments", p).pathSegment(suffix)
                .build().encode().toUri();
        LOG.info("channel operation={} payment={}", suffix.length == 0 ? "lookup" : suffix[0], p);
        var req = HttpRequest.newBuilder(uri).timeout(settings.http().callTimeout()).header("Content-Type",
                "application/json");
        if (encoded) {
            req.header("BeThere-Attempt-Encoding", "base64url");
        }
        if (body == null) {
            req.GET();
        } else {
            req.POST(HttpRequest.BodyPublishers.ofString(json.writeValueAsString(body)));
        }
        String operation = suffix.length == 0 ? "lookup" : suffix[0];
        if (experiment != null) {
            experiment.event("channel_call_start", "paymentId", p, "operation", operation);
        }
        // JDK 21 的请求超时可能在读到响应头后取消。单独等待完整响应，并在到期时撤销传输。
        long deadline = System.nanoTime() + settings.http().callTimeout().toNanos();
        var response = client.sendAsync(req.build(), HttpResponse.BodyHandlers.ofString());
        try {
            var res = response.get(Math.max(0L, deadline - System.nanoTime()), TimeUnit.NANOSECONDS);
            if (res.statusCode() == 404 && body == null) {
                record(operation, "responded");
                return null;
            }
            if (res.statusCode() != 200) {
                throw new IOException("渠道响应状态 " + res.statusCode());
            }
            var result = json.readValue(res.body(), Statement.class);
            if (result == null || !p.equals(result.paymentId()) || result.status() == null
                    || (body instanceof Binding binding && !result.matches(binding))) {
                throw new IOException("渠道回执缺少原支付单或订单绑定不符");
            }
            record(operation, "responded");
            return result;
        } catch (TimeoutException timeout) {
            response.cancel(true);
            record(operation, "timeout");
            throw new HttpTimeoutException("渠道未在总预算内完成响应");
        } catch (InterruptedException ex) {
            response.cancel(true);
            Thread.currentThread().interrupt();
            record(operation, "interrupted");
            throw new IOException("渠道通信被中断", ex);
        } catch (ExecutionException ex) {
            if (ex.getCause() instanceof HttpTimeoutException timeout) {
                record(operation, "timeout");
                throw timeout;
            }
            record(operation, "failed");
            throw new IOException("渠道通信失败", ex.getCause());
        } catch (IOException | tools.jackson.core.JacksonException ex) {
            record(operation, "failed");
            throw new IOException("渠道未提供可信回执", ex);
        } finally {
            if (experiment != null) {
                experiment.event("channel_call_end", "paymentId", p, "operation", operation);
            }
        }
    }

    /**
     * 记录预检或实际出站边界的本机延期，未访问渠道。
     * @param operation 固定渠道操作分类
     */
    void deferred(String operation) {
        record(operation, "breaker_rejected");
    }

    /**
     * 记录同一次逻辑渠道调用的实际结果。
     * @param operation 固定渠道操作分类
     * @param outcome 本地拒绝、应答、超时或通信失败
     */
    private void record(String operation, String outcome) {
        meters.counter("bethere.dependency.operations", "dependency", "payment-channel", "operation", operation,
                "outcome", outcome).increment();
    }
}
