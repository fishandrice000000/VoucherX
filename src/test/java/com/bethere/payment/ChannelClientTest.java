package com.bethere.payment;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpTimeoutException;
import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;

/** 本地渠道先返回响应头后阻塞正文，核实总时限会释放本次 HTTP 调用。 */
class ChannelClientTest {
    /**
     * 用分块响应真实经过 JDK HTTP 客户端，再通过同一客户端访问另一个可用原号。
     * @throws Exception 环回 HTTP 服务启动或测试客户端调用失败
     */
    @Test
    void timesOutBodyAfterHeadersAndContinuesCalling() throws Exception {
        var headersSent = new CountDownLatch(1);
        var releaseBody = new CountDownLatch(1);
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        try (var workers = Executors.newVirtualThreadPerTaskExecutor()) {
            server.setExecutor(workers);
            server.createContext("/payments/p", exchange -> stallBody(exchange, headersSent, releaseBody));
            server.createContext("/payments/absent", exchange -> {
                try (exchange) {
                    exchange.sendResponseHeaders(404, -1);
                }
            });
            server.start();
            try {
                var meters = new SimpleMeterRegistry();
                var settings = new PaymentSettings(URI.create("http://127.0.0.1:" + server.getAddress().getPort()),
                        new PaymentSettings.Http(Duration.ofMillis(300), Duration.ofSeconds(1)), null, true, 512);
                var channel = new ChannelClient(settings, JsonMapper.builder().build(), meters);
                var stalled = workers.submit(() -> channel.call("p", null));
                assertThat(headersSent.await(3, TimeUnit.SECONDS)).isTrue();
                assertThatThrownBy(() -> stalled.get(3, TimeUnit.SECONDS))
                        .hasCauseInstanceOf(HttpTimeoutException.class);
                assertThat(releaseBody.getCount()).isOne();
                assertThat(channel.call("absent", null)).isNull();
                assertThat(meters.get("bethere.dependency.operations").tag("operation", "lookup")
                        .tag("outcome", "timeout").counter().count()).isOne();
            } finally {
                releaseBody.countDown();
                server.stop(0);
            }
        }
    }

    /**
     * 返回完整响应头和正文首片，直到测试结束才允许写入余下正文。
     * @param exchange 测试渠道连接
     * @param headersSent 通知测试已返回响应头
     * @param releaseBody 允许返回剩余正文
     * @throws IOException 本地连接在写入响应时已被取消
     */
    private void stallBody(HttpExchange exchange, CountDownLatch headersSent, CountDownLatch releaseBody)
            throws IOException {
        try (exchange) {
            exchange.sendResponseHeaders(200, 0);
            var body = exchange.getResponseBody();
            body.write('{');
            body.flush();
            headersSent.countDown();
            try {
                releaseBody.await();
            } catch (InterruptedException stopped) {
                Thread.currentThread().interrupt();
            }
        }
    }
}
