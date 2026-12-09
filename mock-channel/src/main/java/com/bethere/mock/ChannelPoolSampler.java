package com.bethere.mock;

import java.sql.SQLException;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import javax.sql.DataSource;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Component;
import com.zaxxer.hikari.HikariDataSource;
import io.micrometer.core.instrument.MeterRegistry;
import jakarta.annotation.PreDestroy;
import tools.jackson.databind.ObjectMapper;

/** 专项评测在渠道进程内每秒读取 Hikari 状态，采集无需借连接或访问付款 HTTP。 */
@Component
@ConditionalOnProperty(name = "bethere.mock.observation.pool-sampling", havingValue = "true")
final class ChannelPoolSampler {
    /** 归档器按固定标记读取本场计量原件。 */
    private static final Logger LOG = LoggerFactory.getLogger(ChannelPoolSampler.class);
    /** 付款、查单和渠道回调共用的实际池。 */
    private final HikariDataSource pool;
    /** 提供该池原生的获取计时和超时计数。 */
    private final MeterRegistry meters;
    /** 输出一行 JSON 样本。 */
    private final ObjectMapper json;
    /** 采集线程与付款和回调线程独立。 */
    private final ScheduledExecutorService executor = Executors.newSingleThreadScheduledExecutor(
            Thread.ofPlatform().daemon().name("channel-pool-sampler").factory());

    /**
     * 保存运行态池与其计量注册表。
     * @param source 渠道实际数据源
     * @param meters 获取计时和超时计数所在的注册表
     * @param json 样本序列化器
     * @throws SQLException 渠道数据源不能取得底层 Hikari 池
     */
    ChannelPoolSampler(DataSource source, MeterRegistry meters, ObjectMapper json) throws SQLException {
        this.pool = source.unwrap(HikariDataSource.class);
        this.meters = meters;
        this.json = json;
    }

    /** 就绪后开始固定周期采集，保留失败样本供覆盖检查。 */
    @EventListener(ApplicationReadyEvent.class)
    void start() {
        executor.scheduleAtFixedRate(this::sample, 0, 1, TimeUnit.SECONDS);
    }

    /** 从内存读取瞬时连接及从进程启动累计的借用、超时数据，同时记录 UTC 时间。 */
    private void sample() {
        long ns = TimeUnit.MILLISECONDS.toNanos(System.currentTimeMillis());
        try {
            var state = pool.getHikariPoolMXBean();
            var acquired = meters.get("hikaricp.connections.acquire").tag("pool", pool.getPoolName()).timer();
            var timeout = meters.get("hikaricp.connections.timeout").tag("pool", pool.getPoolName()).counter();
            var values = Map.of("active", state.getActiveConnections(), "pending", state.getThreadsAwaitingConnection(),
                    "max", pool.getMaximumPoolSize(), "acquireCount", acquired.count(),
                    "acquireNanos", acquired.totalTime(TimeUnit.NANOSECONDS), "timeouts", timeout.count());
            LOG.info("BETHERE_MOCK_POOL {}", json.writeValueAsString(Map.of("ns", ns, "pool", values)));
        } catch (RuntimeException failure) {
            LOG.warn("BETHERE_MOCK_POOL {}",
                    json.writeValueAsString(Map.of("ns", ns, "error", failure.getClass().getSimpleName())));
        }
    }

    /** 应用停止时取消后续采集。 */
    @PreDestroy
    void stop() {
        executor.shutdownNow();
    }
}
