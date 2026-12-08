package com.voucherx.reservation;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.UUID;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.voucherx.admission.CircuitBreaker;
import com.voucherx.admission.CircuitBreaker.State;

import io.lettuce.core.ClientOptions;
import io.lettuce.core.RedisClient;
import io.lettuce.core.RedisURI;
import io.lettuce.core.api.StatefulRedisConnection;
import io.lettuce.core.api.sync.RedisCommands;
import io.lettuce.core.protocol.ProtocolVersion;

/** 只在 D2 实验制品内使用，将故障窗内的真实预占请求发送至可取证的超时代理。 */
final class D2ReserveProbe implements AutoCloseable {
    /** 仅供实验日志关联原号、发送去向及许可阶段。 */
    private static final Logger LOGGER = LoggerFactory.getLogger(D2ReserveProbe.class);
    /** 侧路客户端只负责故障窗内的预占，使用应用的真实命令超时时间。 */
    private final RedisClient client;
    /** 在应用就绪前完成握手，故障发生时直接发送命令。 */
    private final StatefulRedisConnection<String, String> sink;
    /** 发生器原子发布的故障开始、结束两个 UTC 毫秒时间。 */
    private final Path schedule;
    /** 首次读到的完整故障窗口，之后直接复用。 */
    private volatile Window window;

    /**
     * 启动独立测试连接，主 Redis 连接仍用于健康预占、读索引和巡检。
     * @param timeout 应用已配置的 Redis 命令超时
     * @param breaker 此测试制品实例的新预占熔断器
     */
    D2ReserveProbe(Duration timeout, CircuitBreaker breaker) {
        schedule = Path.of(System.getProperty("voucherx.d2.window"));
        RedisURI endpoint = RedisURI.create(System.getProperty("voucherx.d2.sink"));
        endpoint.setTimeout(timeout);
        client = RedisClient.create(endpoint);
        client.setOptions(ClientOptions.builder().protocolVersion(ProtocolVersion.RESP2).autoReconnect(false)
                .disconnectedBehavior(ClientOptions.DisconnectedBehavior.REJECT_COMMANDS).build());
        sink = client.connect();
        LOGGER.atInfo().addKeyValue("event", "d2_breaker").addKeyValue("breaker_id", System.identityHashCode(breaker))
                .log("绑定新预占熔断器的实验计量");
    }

    /**
     * 判断一次预占执行即将进入的链路，并记录对应的原号及熔断许可。
     * @param requestId 当前申请号
     * @param phase 熔断器发放许可时所处的阶段
     * @return 故障窗口内的隔离命令连接，窗口外返回空
     */
    RedisCommands<String, String> route(UUID requestId, State phase) {
        Window observed = window;
        if (observed == null && Files.isRegularFile(schedule)) {
            try {
                var lines = Files.readAllLines(schedule);
                observed = new Window(Long.parseLong(lines.get(0)), Long.parseLong(lines.get(1)));
                window = observed;
            } catch (IOException failure) {
                throw new UncheckedIOException(failure);
            }
        }
        long now = System.currentTimeMillis();
        boolean fault = observed != null && now >= observed.start() && now < observed.end();
        LOGGER.atInfo().addKeyValue("event", "d2_reserve_dispatch").addKeyValue("claim_request_id", requestId)
                .addKeyValue("phase", phase).addKeyValue("fault", fault).addKeyValue("at_ms", now)
                .log("记录预占命令去向");
        return fault ? sink.sync() : null;
    }

    /** 释放测试连接与客户端线程。 */
    @Override
    public void close() {
        sink.close();
        client.shutdown();
    }

    /**
     * 以同机 UTC 时间表示的半开区间，供正式发流标记使用。
     * @param start 首个允许导向超时代理的毫秒
     * @param end 恢复主 Redis 的毫秒
     */
    private record Window(long start, long end) {
    }
}
