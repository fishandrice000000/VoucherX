package com.voucherx.claim;

import java.io.BufferedWriter;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.function.Supplier;

import org.apache.ibatis.executor.statement.StatementHandler;
import org.apache.ibatis.mapping.MappedStatement;
import org.apache.ibatis.plugin.Interceptor;
import org.apache.ibatis.plugin.Intercepts;
import org.apache.ibatis.plugin.Invocation;
import org.apache.ibatis.plugin.Signature;
import org.apache.ibatis.reflection.SystemMetaObject;
import org.apache.ibatis.session.ResultHandler;
import org.springframework.stereotype.Component;

import com.voucherx.identity.DevelopmentCredentials.Credential;
import com.voucherx.identity.DevelopmentCredentials.Role;

/** D1 实验制品按原号记录入口线程实际下发的前置查询和 Redis 判定。 */
@Component
@Intercepts(@Signature(type = StatementHandler.class, method = "query", args = { Statement.class,
        ResultHandler.class }))
public final class D1ReadProbe implements Interceptor {
    /** 当前提交线程的观测，后台线程不继承。 */
    private static final ThreadLocal<D1ReadProbe> CURRENT = new ThreadLocal<>();
    /** 每个请求独占的事件序列和时间戳，完成时一次写出。 */
    private final StringBuilder events = new StringBuilder();
    /** 开始登记事务后跳过后续 SQL。 */
    private boolean front = true;
    /** 仅写本场目录的新文件，两版均使用相同的缓冲策略。 */
    private static BufferedWriter output;

    /**
     * 用独立账号预生成真实鉴权索引的输入，避免将十余万条凭据逐个绑定到 Spring 配置。
     * @param seed 已配置的商户和首个用户凭据
     * @return 保留商户及首个账号并补齐本场用户的凭据
     */
    public static List<Credential> accounts(List<Credential> seed) {
        String first = seed.stream().filter(c -> Long.valueOf(1).equals(c.userId())).findFirst().orElseThrow().token();
        String prefix = first.substring(0, first.lastIndexOf('-') + 1);
        var expanded = new ArrayList<>(seed);
        int count = Integer.parseInt(System.getProperty("d1.users"));
        for (long id = 2; id <= count; id++) {
            expanded.add(new Credential(prefix + id, Role.USER, null, id));
        }
        return expanded;
    }

    /**
     * 记录提交服务入口，退出时把该请求的证据写入实验文件。
     * @param <T> 业务答复类型
     * @param id 客户端申请号
     * @param action 原有业务代码
     * @return 原提交结果
     */
    public static <T> T observe(UUID id, Supplier<T> action) {
        var row = new D1ReadProbe();
        row.events.append(id);
        CURRENT.set(row);
        try {
            mark("enter");
            return action.get();
        } finally {
            CURRENT.remove();
            save(row.events.toString());
        }
    }

    /**
     * 记录当前线程上的入口事件及 UTC 毫秒。
     * @param kind 查询或 Redis 分支名称
     */
    public static void mark(String kind) {
        var row = CURRENT.get();
        if (row != null) {
            row.events.append(',').append(kind).append('@').append(System.currentTimeMillis());
        }
    }

    /** 受理事务开始后停止计量这笔请求的前置读。 */
    public static void endReads() {
        var row = CURRENT.get();
        if (row != null) {
            row.front = false;
        }
    }

    /**
     * 将单行证据写入同一个缓冲流，JVM 有序退出时关闭文件。
     * @param line 含申请号及事件的行
     */
    private static synchronized void save(String line) {
        try {
            if (output == null) {
                output = Files.newBufferedWriter(Path.of(System.getProperty("d1.entries")),
                        StandardOpenOption.CREATE_NEW);
                Runtime.getRuntime().addShutdownHook(new Thread(D1ReadProbe::close));
            }
            output.write(line);
            output.newLine();
        } catch (IOException failure) {
            throw new UncheckedIOException(failure);
        }
    }

    /** 将剩余观测写完，关闭本场文件。 */
    private static synchronized void close() {
        try {
            output.close();
        } catch (IOException failure) {
            throw new UncheckedIOException(failure);
        }
    }

    /**
     * 仅在实际 StatementHandler 即将提交查询时记录两类指定语句。
     * @param invocation MyBatis 查询调用
     * @return 原查询结果
     * @throws Throwable 数据库或原调用抛出错误时向上传播
     */
    @Override
    public Object intercept(Invocation invocation) throws Throwable {
        var row = CURRENT.get();
        if (row != null && row.front) {
            var mapped = (MappedStatement) SystemMetaObject.forObject(invocation.getTarget())
                    .getValue("delegate.mappedStatement");
            switch (mapped.getId()) {
                case "com.voucherx.claim.ClaimRequestMapper.findById" -> mark("request_sql");
                case "com.voucherx.activity.CouponActivityMapper.findClaimEntry" -> mark("activity_sql");
                default -> {
                }
            }
        }
        return invocation.proceed();
    }
}
