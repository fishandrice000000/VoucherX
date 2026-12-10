package com.bethere.eval;

import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.mock;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.jdbc.core.simple.JdbcClient;

/** 验证探针的双重启用条件、首投注入范围与原号并发协调。 */
final class ExperimentProbeTest {
    /**
     * 普通部署、仅开启实验开关和仅 test 环境都不能取得实验探针。
     */
    @Test
    void requiresBothTestAndProbeSwitch() {
        var context = new ApplicationContextRunner().withBean(JdbcClient.class, () -> mock(JdbcClient.class))
                .withUserConfiguration(ExperimentProbe.class, ExperimentSql.class);
        context.run(c -> assertThat(c).doesNotHaveBean(ExperimentProbe.class));
        context.withPropertyValues("bethere.eval.probes=true")
                .run(c -> assertThat(c).doesNotHaveBean(ExperimentProbe.class));
        var test = context.withPropertyValues("spring.profiles.active=test");
        test.run(c -> assertThat(c).doesNotHaveBean(ExperimentProbe.class));
        test.withPropertyValues("bethere.eval.probes=true").run(c -> {
            assertThat(c).hasSingleBean(ExperimentProbe.class).hasSingleBean(ExperimentSql.class);
            assertThat(c.getBean(ExperimentProbe.class).fallbackBypass).isFalse();
        });
    }

    /** 未选原号及支付消息不会触发锁票首次漏投，已命中原号再次投递可正常进行。 */
    @Test
    void skipsOnlySelectedFirstEnqueue() {
        var probe = new ExperimentProbe(null, false, false);
        UUID id = UUID.randomUUID();
        probe.register("skip-lock", List.of(id));
        assertThat(probe.skipFirst("PAYMENT_CONFIRMED", id.toString())).isFalse();
        assertThat(probe.skipFirst("LOCK_ORDER", UUID.randomUUID().toString())).isFalse();
        assertThat(probe.skipFirst("LOCK_ORDER", id.toString())).isTrue();
        assertThat(probe.skipFirst("LOCK_ORDER", id.toString())).isFalse();
        assertThatThrownBy(() -> probe.release(id)).isInstanceOf(IllegalArgumentException.class);
    }

    /**
     * 同号八路在汇合后返回业务值；显式放行让消费者完成。
     * @throws Exception 并发任务未在上限内完成
     */
    @Test
    void coordinatesSeparateRetryAndConsumerGates() throws Exception {
        var probe = new ExperimentProbe(null, false, false);
        var id = UUID.randomUUID();
        var ready = new CountDownLatch(8);
        probe.register("pause-lock", List.of(id));
        try (var callers = Executors.newVirtualThreadPerTaskExecutor()) {
            var consumer = callers.submit(() -> probe.waitLock(id));
            var requests = new java.util.ArrayList<java.util.concurrent.Future<Integer>>();
            for (int i = 0; i < 8; i++) {
                int lane = i;
                requests.add(callers.submit(() -> {
                    probe.arrived("r" + lane, true, "POST", "/api/test");
                    try {
                        return probe.submission(id, () -> {
                            ready.countDown();
                            return lane;
                        });
                    } finally {
                        probe.finished(202, "POST", "/api/test", false);
                    }
                }));
            }
            assertThat(ready.await(1, TimeUnit.SECONDS)).isTrue();
            for (int i = 0; i < requests.size(); i++) {
                assertThat(requests.get(i).get(1, TimeUnit.SECONDS)).isEqualTo(i);
            }
            assertThat(consumer.isDone()).isFalse();
            probe.release(id);
            consumer.get(1, TimeUnit.SECONDS);
        }
    }
}
