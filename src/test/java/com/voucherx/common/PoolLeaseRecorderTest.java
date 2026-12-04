package com.voucherx.common;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import com.zaxxer.hikari.HikariDataSource;

/** 使用 JDBC 替身核对跨线程借还、在途快照和提交时记录的业务身份。 */
final class PoolLeaseRecorderTest {
    /** 创建连接统计离线用例。 */
    PoolLeaseRecorderTest() {
    }

    /**
     * 两个业务线程在不同阶段借连接并提交，管理端先读在途状态，再核对最终结算。
     * @throws Exception JDBC 替身、工作线程或同步点未按预期完成
     */
    @Test
    @Timeout(20)
    @SuppressWarnings("unchecked")
    void snapshotIncludesPublishedEventsAndPreservesTheCaller() throws Exception {
        var probe = new PoolLeaseProbe(true, false);
        var source = mock(HikariDataSource.class);
        var first = mock(Connection.class);
        var second = mock(Connection.class);
        when(first.unwrap(any())).thenThrow(new SQLException("测试连接没有驱动会话"));
        when(second.unwrap(any())).thenThrow(new SQLException("测试连接没有驱动会话"));
        var warmup = mock(Connection.class);
        when(warmup.unwrap(any())).thenThrow(new SQLException("测试连接没有驱动会话"));
        when(source.getConnection()).thenReturn(warmup, first, second);
        var ordinary = probe.instrument(source, false);
        var redemption = probe.instrument(source, true);
        var ready = new CountDownLatch(2);
        var release = new CountDownLatch(1);
        var id = UUID.randomUUID();
        try (var threads = Executors.newFixedThreadPool(2)) {
            ordinary.getConnection().close();
            probe.start(System.currentTimeMillis() * 1_000_000L);
            assertThrows(IllegalStateException.class, () -> probe.start(1));
            var tasks = List.of(ordinary, redemption).stream()
                    .map(pool -> threads.submit(() -> PoolLeaseProbe.withRequest(id, () -> {
                        try (var connection = pool.getConnection()) {
                            connection.commit();
                            ready.countDown();
                            assertTrue(release.await(10, TimeUnit.SECONDS));
                            return Thread.currentThread().getName();
                        } catch (Exception failure) {
                            throw new AssertionError(failure);
                        }
                    }))).toList();
            try {
                assertTrue(ready.await(10, TimeUnit.SECONDS));
                var snapshot = probe.read();
                assertEquals(3L, snapshot.get("borrowed"));
                assertEquals(2, snapshot.get("active"));
                assertEquals(1L, snapshot.get("returned"));
                assertEquals(1L, snapshot.get("preAnchorReturns"));
            } finally {
                release.countDown();
            }
            var names = List.of(tasks.get(0).get(), tasks.get(1).get());
            when(source.getConnection()).thenThrow(new SQLException("借用失败"));
            assertThrows(SQLException.class, ordinary::getConnection);
            var finished = probe.read();
            assertEquals(0, finished.get("active"));
            assertEquals(3L, finished.get("returned"));
            assertEquals(1L, finished.get("borrowFailures"));
            var details = (Map<?, ?>) finished.get("commitDetails");
            var seconds = (Map<?, Map<?, ?>>) details.get("seconds");
            var samples = seconds.values().stream().flatMap(s -> ((List<Map<?, ?>>) s.get("samples")).stream())
                    .toList();
            assertEquals(2, samples.size());
            assertEquals(2L, samples.stream().map(s -> s.get("lease")).distinct().count());
            assertTrue(samples.stream().allMatch(s -> id.toString().equals(s.get("requestId"))));
            for (var sample : samples) {
                String stage = sample.get("stage").toString();
                assertEquals(names.get(stage.equals("REDEMPTION") ? 1 : 0), sample.get("thread"));
                assertEquals(1, sample.get("ordinal"));
            }
            var rows = (Map<?, Map<?, PoolLeaseProbe.Row>>) finished.get("seconds");
            var measured = rows.values().stream().flatMap(s -> s.values().stream()).toList();
            assertEquals(2L, measured.stream().mapToLong(row -> row.borrowed).sum());
            assertEquals(2L, measured.stream().mapToLong(row -> row.returned).sum());
            assertEquals(measured.stream().mapToLong(row -> row.completedHoldNs).sum(),
                    measured.stream().mapToLong(row -> row.heldNs).sum());
        } finally {
            probe.disable();
        }
    }
}
