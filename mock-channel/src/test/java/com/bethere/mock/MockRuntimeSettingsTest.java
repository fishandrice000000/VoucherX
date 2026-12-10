package com.bethere.mock;

import static org.assertj.core.api.Assertions.assertThat;
import java.net.URI;
import java.time.Duration;
import java.util.List;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;

/** 核对渠道实际预算可提取，带凭据的地址和定向实验原号不会进入快照。 */
class MockRuntimeSettingsTest {
    /** 用独立评测凭据和非默认回调等待生成可解析的一行。 */
    @Test
    void exposesSelectedBudgetsOnly() {
        var callback = new ChannelSettings.Callback(Duration.ofMillis(123), Duration.ofSeconds(2), 2,
                List.of(Duration.ofSeconds(7)));
        var settings = new ChannelSettings(URI.create("http://secret-address/private"), callback, Duration.ZERO,
                new ChannelSettings.FaultInjection(true, "DECLINE", List.of("private-target")),
                100, 120, "trial-run", "private-observation-token-0123456789");
        String line = MockRuntimeSettings.snapshot(settings, new ChannelLedger());
        assertThat(line).doesNotContain("\n", "secret-address", "private-target", "private-observation-token",
                "callback-url", "targets");
        var root = JsonMapper.builder().build().readTree(line);
        assertThat(root.get("process").asString()).isEqualTo("mock-channel");
        var values = root.get("settings");
        assertThat(values.get("bethere.mock.callback.retry-delays").get(0).asString()).isEqualTo("PT7S");
        assertThat(values.get("bethere.mock.pay-delay-max-millis").asInt()).isEqualTo(120);
        assertThat(root.get("runId").asString()).isEqualTo("trial-run");
        assertThat(values.get("bethere.mock.fault-injection.mode").asString()).isEqualTo("DECLINE");
    }
}
