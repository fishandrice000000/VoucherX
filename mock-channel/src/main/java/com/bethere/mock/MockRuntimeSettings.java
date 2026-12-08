package com.bethere.mock;

import java.sql.SQLException;
import java.time.Duration;
import java.util.Map;
import java.util.TreeMap;
import javax.sql.DataSource;
import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Component;
import tools.jackson.databind.json.JsonMapper;

/** 渠道就绪时输出归档器可提取的回调、实验故障与专用连接池预算。 */
@Component
public class MockRuntimeSettings {
    /** 单行 JSON 的固定标记与平台一致。 */
    private static final Logger LOG = LoggerFactory.getLogger(MockRuntimeSettings.class);

    /** 从实际渠道数据源和回调设置取得可公开的字段。
     * @param event 已启动的独立 Mock 上下文
     * @throws SQLException 配置的数据源无法提供实际 Hikari 预算
     */
    @EventListener
    public void ready(ApplicationReadyEvent event) throws SQLException {
        var app = event.getApplicationContext();
        var pool = app.getBean(DataSource.class).unwrap(HikariDataSource.class);
        LOG.info("BETHERE_RUNTIME_SETTINGS {}", snapshot(app.getBean(ChannelSettings.class), pool));
    }

    /** 输出回调时限与每次重试延时，并排除服务地址、凭据以及定向故障原号。
     * @param config 真实绑定的渠道配置
     * @param pool 服务使用的连接池
     * @return 单行 JSON 数值和模式快照
     */
    static String snapshot(ChannelSettings config, HikariConfig pool) {
        var out = new TreeMap<String, Object>();
        out.put("spring.datasource.hikari.minimum-idle", pool.getMinimumIdle());
        out.put("spring.datasource.hikari.maximum-pool-size", pool.getMaximumPoolSize());
        out.put("bethere.mock.artificial-delay", config.artificialDelay().toString());
        out.put("bethere.mock.fault-injection.enabled", config.faultInjection().enabled());
        if (config.faultInjection().enabled()) {
            out.put("bethere.mock.fault-injection.mode", config.faultInjection().mode());
        }
        String key = "bethere.mock.callback.";
        out.put(key + "connect-timeout", config.callback().connectTimeout().toString());
        out.put(key + "call-timeout", config.callback().callTimeout().toString());
        out.put(key + "max-attempts", config.callback().maxAttempts());
        out.put(key + "retry-delays", config.callback().retryDelays().stream().map(Duration::toString).toList());
        return JsonMapper.builder().build().writeValueAsString(Map.of("process", "mock-channel", "settings", out));
    }
}
