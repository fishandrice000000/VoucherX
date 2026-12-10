package com.bethere.mock;

import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;
import java.math.BigDecimal;
import java.net.URI;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.web.server.ResponseStatusException;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/** 核对真实调用分支写入的单行命中事件及原号。 */
@ExtendWith(OutputCaptureExtension.class)
class ChannelFaultHitTest {
    /** 选定的真实动作分别产生故障事件；同一服务上的健康操作没有命中。
     * @param output 当前用例的日志
     */
    @Test
    void recordsEachTransportEffectAtItsOperation(CapturedOutput output) {
        var p = UUID.randomUUID();
        String a = "attempt\nwith-quote\"";
        var binding = new ChannelProtocol.Binding(5, 18000, BigDecimal.TEN);
        var ledger = mock(ChannelLedger.class);
        var lose = new ChannelHttp(ledger, settings("LOSE_REPLY", p.toString()));
        assertThatThrownBy(() -> lose.pay(p, a, null, binding)).isInstanceOf(ResponseStatusException.class);
        verify(ledger).pay(p, a, binding, false);
        var unavailable = new ChannelHttp(ledger, settings("UNAVAILABLE", p.toString()));
        assertThatThrownBy(() -> unavailable.read(p)).isInstanceOf(ResponseStatusException.class);
        verify(ledger, never()).query(p);
        unavailable.read(UUID.randomUUID());
        var callback = new CallbackDelivery(ledger, settings("DROP_CALLBACK", "n1"),
                JsonMapper.builder().build());
        var statement = new ChannelProtocol.Statement(p.toString(), 5, 18000, BigDecimal.TEN, "OPEN", a,
                "DECLINED", null, null, null, null, null, null);
        try {
            callback.deliver(new ChannelLedger.Delivery(new ChannelProtocol.Notice("n1", statement),
                    1, "IN_FLIGHT", null, null));
        } finally {
            callback.shutdown();
        }
        var events = events(output);
        assertThat(events).hasSize(3);
        assertThat(events.stream().map(n -> n.get("operation").asString()).toList()).containsExactly("pay", "read",
                "callback");
        assertThat(events.stream().map(n -> n.get("mode").asString()).toList()).containsExactly("LOSE_REPLY",
                "UNAVAILABLE", "DROP_CALLBACK");
        for (var event : events) {
            assertThat(event.get("paymentId").asString()).isEqualTo(p.toString());
            assertThat(Instant.parse(event.get("time").asString())).isNotNull();
        }
        assertThat(events.get(0).get("attemptId").asString()).isEqualTo(a);
        assertThat(events.get(1).has("attemptId")).isFalse();
        assertThat(events.get(2).get("attemptId").asString()).isEqualTo(a);
        assertThat(events.get(2).get("noticeId").asString()).isEqualTo("n1");
    }

    /** 选择故障的类型和单个原号，回调只领取一次。
     * @param mode 生效类型
     * @param target 命中的原号
     * @return 渠道测试参数
     */
    private ChannelSettings settings(String mode, String target) {
        var cb = new ChannelSettings.Callback(Duration.ofMillis(100), Duration.ofSeconds(1), 1, List.of());
        return new ChannelSettings(URI.create("http://localhost/callback"), cb, Duration.ZERO,
                new ChannelSettings.FaultInjection(true, mode, List.of(target)), 0, 0, "", "");
    }

    /** 仅收集完整日志行中的固定标记，原号如含换行必须已在 JSON 内转义。
     * @param output 当前用例的日志
     * @return 按发生顺序解析的事件
     */
    static List<JsonNode> events(CapturedOutput output) {
        String marker = "BETHERE_FAULT_HIT ";
        var json = JsonMapper.builder().build();
        return output.getAll().lines().filter(s -> s.contains(marker))
                .map(s -> json.readTree(s.substring(s.indexOf(marker) + marker.length()))).toList();
    }
}
