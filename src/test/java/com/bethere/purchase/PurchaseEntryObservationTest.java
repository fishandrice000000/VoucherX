package com.bethere.purchase;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

import java.sql.Connection;
import java.sql.SQLException;
import java.time.Clock;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import org.junit.jupiter.api.Test;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.mock.env.MockEnvironment;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.web.method.HandlerMethod;
import org.springframework.web.servlet.handler.MappedInterceptor;

import com.bethere.session.TicketSessionMapper;
import com.bethere.common.PurchaseEntryProbe;
import com.bethere.common.PoolLeaseProbe;
import com.bethere.http.RequestArrivalFilter;
import com.bethere.identity.DevelopmentCredentials;
import com.bethere.identity.DevelopmentCredentials.Credential;
import com.bethere.identity.DevelopmentCredentials.Role;
import com.bethere.identity.PublicationAuthenticationConfig;
import com.bethere.reservation.PurchaseReservation;
import com.zaxxer.hikari.HikariDataSource;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.SpanContext;
import io.opentelemetry.api.trace.TraceFlags;
import io.opentelemetry.api.trace.TraceState;

/** 用内存 JDBC 替身沿过滤器、认证、购票读事务和受理写事务检查采样边界。 */
final class PurchaseEntryObservationTest {
    /** JUnit 创建当前验证实例。 */
    PurchaseEntryObservationTest() {
    }

    /**
     * 以同一账号执行两个采样请求和一个未采样请求，检查索引候选数、身份、读连接边界和提交归属。
     * @throws Exception 内存过滤器、事务代理或测试夹具初始化失败
     */
    @Test
    @SuppressWarnings("unchecked")
    void capturesOnlySampledPurchaseWrites() throws Exception {
        var ctor = PoolLeaseProbe.class.getDeclaredConstructor(boolean.class, boolean.class);
        ctor.setAccessible(true);
        var pool = ctor.newInstance(true, false);
        try {
            ReflectionTestUtils.setField(pool, "purchaseEntryDetails", true);
            var source = mock(HikariDataSource.class);
            var connection = mock(Connection.class);
            when(source.getConnection()).thenReturn(connection);
            when(connection.getAutoCommit()).thenReturn(true);
            when(connection.unwrap(any())).thenThrow(new SQLException("内存夹具没有物理会话"));
            HikariDataSource observed = ReflectionTestUtils.invokeMethod(pool, "instrument", source, false);
            var tx = new DataSourceTransactionManager(observed);
            var mapper = mock(PurchaseRequestMapper.class);
            var reader = new MySqlPurchaseQueryService(mapper, null, tx);
            var writer = new MySqlPurchaseRegistrationService(mock(TicketSessionMapper.class), mapper, reader, null,
                    null,
                    null, tx, new RegistrationSettings(RegistrationSettings.Mode.SINGLE, 1, 1, 1),
                    java.util.Optional.empty(), new PurchaseHandoff("mysql", ""));
            var filter = new RequestArrivalFilter(Clock.systemUTC());
            ReflectionTestUtils.setField(filter, "purchaseEntryDetails", true);
            var env = new MockEnvironment();
            env.setActiveProfiles("test");
            var credentials = new DevelopmentCredentials(List.of(new Credential("organizer", Role.ORGANIZER, 1L, null),
                    new Credential("first", Role.USER, null, 1L), new Credential("second", Role.USER, null, 2L)));
            MappedInterceptor auth = ReflectionTestUtils.invokeMethod(new PublicationAuthenticationConfig(),
                    "publicationAuthentication", credentials, env, new SimpleMeterRegistry());
            var handler = new HandlerMethod(mock(PurchaseController.class),
                    PurchaseController.class.getMethod("submit", long.class, long.class, Instant.class,
                            PurchaseController.SubmitRequest.class));
            pool.start(System.currentTimeMillis() * 1_000_000L);
            var ids = List.of(UUID.randomUUID(), UUID.randomUUID(), UUID.randomUUID());
            for (int i = 0; i < ids.size(); i++) {
                var id = ids.get(i);
                boolean sampled = i != 1;
                String trace = id.toString().replace("-", "");
                var span = Span.wrap(SpanContext.create(trace, trace.substring(0, 16),
                        sampled ? TraceFlags.getSampled() : TraceFlags.getDefault(), TraceState.getDefault()));
                var request = new MockHttpServletRequest("POST", "/api/sessions/1/purchase-requests");
                request.addHeader("Authorization", "Bearer second");
                var response = new MockHttpServletResponse();
                try (var scope = span.makeCurrent()) {
                    filter.doFilter(request, response, (req, resp) -> {
                        assertTrue(assertDoesNotThrow(() -> auth.preHandle(request, response, handler)));
                        assertEquals(2L, request.getAttribute(PurchaseController.USER_ID));
                        PoolLeaseProbe.withRequest(id, () -> {
                            assertTrue(assertDoesNotThrow(() -> reader.findForSubmission(2, 1, id)).isEmpty());
                            return writer.accept(new SubmitPurchaseCommand(2, 1, id, Instant.now(), false),
                                    new PurchaseReservation(1, 1, 2, id), "fake");
                        });
                        Object probe = request.getAttribute(PurchaseEntryProbe.class.getName());
                        assertEquals(sampled, probe != null);
                        if (sampled) {
                            assertEquals(1, ReflectionTestUtils.getField(probe, "comparisons"));
                            assertEquals(2L, ReflectionTestUtils.getField(probe, "authenticatedUser"));
                            assertNotNull(ReflectionTestUtils.getField(probe, "firstJdbc"));
                            assertTrue((long) ReflectionTestUtils.getField(probe, "readLease") > 0);
                        }
                    });
                }
            }
            var details = (Map<?, ?>) pool.read().get("commitDetails");
            var seconds = (Map<?, Map<?, ?>>) details.get("seconds");
            var retained = seconds.values().stream().flatMap(s -> ((List<Map<?, ?>>) s.get("samples")).stream())
                    .filter(s -> s.containsKey("entryTrace")).toList();
            assertEquals(List.of(ids.get(0).toString(), ids.get(2).toString()),
                    retained.stream().map(s -> s.get("requestId")).toList());
            for (var row : retained) {
                assertEquals("PURCHASE_WRITE", row.get("stage").toString());
                assertEquals(row.get("requestId").toString().replace("-", ""), row.get("entryTrace"));
            }
        } finally {
            ReflectionTestUtils.invokeMethod(pool, "disable");
        }
    }
}
