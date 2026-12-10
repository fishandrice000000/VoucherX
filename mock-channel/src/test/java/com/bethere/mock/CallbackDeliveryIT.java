package com.bethere.mock;

import static org.assertj.core.api.Assertions.*;

import java.math.BigDecimal;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;

/** 在独立 HTTP 接收方验证同原号重试、实际 ACK 与额度耗尽。 */
class CallbackDeliveryIT {
    /** 每个用例的独立账本。 */
    private final ChannelLedger ledger = new ChannelLedger();
    /** 两次尝试的退避预算。 */
    private final ChannelSettings.Callback budget = new ChannelSettings.Callback(Duration.ofMillis(300),
            Duration.ofSeconds(1), 2, List.of(Duration.ofMillis(30)));

    /** 对方第一次拒收后退避，第二次发送相同内容并收悉。旧领取结果无法覆盖 ACK。
     * @throws Exception 本机 HTTP 服务绑定失败或等待领取时被中断
     */
    @Test
    void retriesSameNotificationAndRecordsAcknowledgement() throws Exception {
        var p = UUID.randomUUID();
        var b = new ChannelProtocol.Binding(9, 18000, new BigDecimal("3100000000"));
        ledger.pay(p, "same", b, false);
        var http = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        var bodies = new CopyOnWriteArrayList<String>();
        var calls = new AtomicInteger();
        http.createContext("/", exchange -> {
            try (exchange) {
                bodies.add(new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8));
                exchange.sendResponseHeaders(calls.incrementAndGet() == 1 ? 503 : 204, -1);
            }
        });
        http.start();
        var settings = new ChannelSettings(URI.create("http://127.0.0.1:" + http.getAddress().getPort()),
                budget, Duration.ZERO, new ChannelSettings.FaultInjection(false, null, null), 0, 0, "", "");
        var sender = new CallbackDelivery(ledger, settings, JsonMapper.builder().build());
        try {
            var first = ledger.claim();
            sender.deliver(first);
            assertThat(delivery().status()).isEqualTo("PENDING");
            sender.deliver(ledger.claim());
            ledger.complete(first, false, budget);
            assertThat(bodies).hasSize(2);
            assertThat(bodies.getFirst()).contains(delivery().notice().noticeId()).isEqualTo(bodies.getLast());
            assertThat(delivery().status()).isEqualTo("ACKNOWLEDGED");
            assertThat(delivery().acknowledgedAt()).isNotNull();
            assertThat(delivery().sentCount()).isEqualTo(2);
        } finally {
            sender.shutdown();
            http.stop(0);
        }
    }

    /** 已耗尽通知继续保留事实，同号重放不另行排队。
     * @throws InterruptedException 领取等待被中断
     */
    @Test
    void exhaustsWithoutCreatingANewNotice() throws InterruptedException {
        var p = UUID.randomUUID();
        var b = new ChannelProtocol.Binding(12, 18000, new BigDecimal("3100000000"));
        var payment = ledger.pay(p, "a", b, false);
        ledger.complete(ledger.claim(), false, budget);
        ledger.complete(ledger.claim(), false, budget);
        assertThat(ledger.pay(p, "a", b, false)).isEqualTo(payment);
        assertThat(delivery().status()).isEqualTo("EXHAUSTED");
        assertThat(delivery().nextSendAt()).isNull();
        assertThat(delivery().sentCount()).isEqualTo(2);
        assertThat(ledger.status("run").get("scheduled")).isEqualTo(0);
    }

    /** 取该用例唯一通知的一致快照。
     * @return 当前发送状态
     */
    private ChannelLedger.Delivery delivery() {
        return ledger.snapshot("run").attempts().getFirst().delivery();
    }
}
