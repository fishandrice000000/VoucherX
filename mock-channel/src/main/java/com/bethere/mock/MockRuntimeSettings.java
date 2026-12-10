package com.bethere.mock;

import java.time.Duration;
import java.util.Map;
import java.util.TreeMap;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Component;
import tools.jackson.databind.json.JsonMapper;

/** 渠道就绪时输出进程身份、回调预算、故障和延时的生效值。 */
@Component
public class MockRuntimeSettings {
    /** 单行 JSON 固定标记与平台一致。 */
    private static final Logger LOG = LoggerFactory.getLogger(MockRuntimeSettings.class);

    /** 记录当前进程和已绑定的配置。
     * @param event 已启动的独立 Mock 上下文
     */
    @EventListener
    public void ready(ApplicationReadyEvent event) {
        var app = event.getApplicationContext();
        LOG.info("BETHERE_RUNTIME_SETTINGS {}",
                snapshot(app.getBean(ChannelSettings.class), app.getBean(ChannelLedger.class)));
    }

    /** 输出实际参数，省略凭据、回调地址和故障目标原号。
     * @param config 真实绑定的渠道配置
     * @param ledger 进程内账本及其启动身份
     * @return 单行 JSON 配置快照
     */
    static String snapshot(ChannelSettings config, ChannelLedger ledger) {
        var out = new TreeMap<String, Object>();
        out.put("bethere.mock.ledger-format", ChannelLedger.FORMAT);
        out.put("bethere.mock.artificial-delay", config.artificialDelay().toString());
        out.put("bethere.mock.pay-delay-min-millis", config.payDelayMinMillis());
        out.put("bethere.mock.pay-delay-max-millis", config.payDelayMaxMillis());
        out.put("bethere.mock.fault-injection.enabled", config.faultInjection().enabled());
        if (config.faultInjection().enabled()) {
            out.put("bethere.mock.fault-injection.mode", config.faultInjection().mode());
        }
        String key = "bethere.mock.callback.";
        out.put(key + "connect-timeout", config.callback().connectTimeout().toString());
        out.put(key + "call-timeout", config.callback().callTimeout().toString());
        out.put(key + "max-attempts", config.callback().maxAttempts());
        out.put(key + "retry-delays", config.callback().retryDelays().stream().map(Duration::toString).toList());
        out.put(key + "concurrency", CallbackDelivery.LIMIT);
        return JsonMapper.builder().build().writeValueAsString(Map.of("process", "mock-channel", "settings", out,
                "bootId", ledger.status(config.observationRunId()).get("bootId"), "runId", config.observationRunId()));
    }
}
