package com.bethere.common;

import java.io.IOException;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.PreparedStatement;
import java.util.UUID;

import io.opentelemetry.api.GlobalOpenTelemetry;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.context.Scope;

/** 给已采样的锁票 JDBC 调用附加借用的会话和当前 Linux 线程的调度计数。 */
final class LockSqlProbe {
    /** Linux 为当前调用线程提供的累计运行和就绪等待时间。 */
    private static final Path SCHEDSTAT = Path.of("/proc/thread-self/schedstat");

    /** 该工具只通过静态方法装饰诊断连接。 */
    private LockSqlProbe() {
    }

    /**
     * 识别申请准备点查、读取固定桶数的场次点查、建单和申请成功更新。
     * @param statement 原预编译语句
     * @param sql MyBatis 交给驱动的 SQL
     * @param preparation 当前连接是否用于锁票准备
     * @param session MySQL 物理会话号
     * @param request 业务申请号
     * @param lease 本轮连接借用序号
     * @return 目标语句的代理或原语句
     */
    static PreparedStatement wrap(PreparedStatement statement, String sql, boolean preparation, long session,
            UUID request, long lease) {
        if (!Span.current().getSpanContext().isSampled()) {
            return statement;
        }
        String text = sql.strip().replaceAll("\\s+", " ");
        String operation;
        if (preparation && text.contains(" FROM purchase_request ")) {
            operation = "read_purchase";
        } else if (text.contains(" FROM ticket_session ") && text.contains("bucket_count")) {
            operation = "read_session";
        } else if (!preparation && text.startsWith("INSERT INTO ticket_order")) {
            operation = "insert_ticket";
        } else if (!preparation && text.startsWith("UPDATE purchase_request SET status = 'SUCCEEDED'")) {
            operation = "complete_purchase";
        } else {
            return statement;
        }
        return (PreparedStatement) Proxy.newProxyInstance(PreparedStatement.class.getClassLoader(),
                new Class<?>[] { PreparedStatement.class }, (proxy, method, args) -> {
                    if (!method.getName().startsWith("execute")) {
                        return invoke(statement, method, args);
                    }
                    Span span = GlobalOpenTelemetry.getTracer("bethere.eval.sql").spanBuilder(operation).startSpan();
                    try (Scope ignored = span.makeCurrent()) {
                        span.setAttribute("vx.session", session).setAttribute("vx.lease", lease)
                                .setAttribute("vx.request", request.toString());
                        long begin = System.nanoTime();
                        long before = delay();
                        try {
                            Object result = invoke(statement, method, args);
                            span.setAttribute("vx.success", true);
                            return result;
                        } finally {
                            long after = delay();
                            span.setAttribute("vx.sched_window_ns", System.nanoTime() - begin);
                            if (before >= 0 && after >= before && after > 0) {
                                span.setAttribute("vx.runqueue_ns", after - before);
                            }
                            try {
                                span.setAttribute("vx.tid", Files.readSymbolicLink(Path.of("/proc/thread-self"))
                                        .getFileName().toString());
                            } catch (IOException | SecurityException ignoredTid) {
                                // 原生线程号不可读时，保留 JDBC 和服务端配对。
                            }
                        }
                    } finally {
                        span.end();
                    }
                });
    }

    /**
     * 读取当前平台线程累计处于运行队列的纳秒数。
     * @return 可读计数，缺失或无法解析时返回负一
     */
    static long delay() {
        if (Thread.currentThread().isVirtual()) {
            return -1;
        }
        try {
            String[] fields = Files.readString(SCHEDSTAT).strip().split("\\s+");
            return fields.length >= 2 ? Long.parseLong(fields[1]) : -1;
        } catch (IOException | SecurityException | NumberFormatException ignored) {
            return -1;
        }
    }

    /**
     * 将语句调用委托给原驱动并原样传播异常。
     * @param statement 原预编译语句
     * @param method JDBC 方法
     * @param args 原始参数
     * @return 方法返回值
     * @throws Throwable 底层驱动调用失败或反射无法访问时抛出
     */
    private static Object invoke(PreparedStatement statement, Method method, Object[] args) throws Throwable {
        try {
            return method.invoke(statement, args);
        } catch (InvocationTargetException error) {
            throw error.getCause();
        }
    }
}
