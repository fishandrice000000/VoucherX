package com.voucherx.claim;

import java.lang.reflect.Proxy;
import java.sql.PreparedStatement;
import java.util.List;
import java.util.UUID;

import org.apache.ibatis.builder.StaticSqlSource;
import org.apache.ibatis.mapping.MappedStatement;
import org.apache.ibatis.mapping.SqlCommandType;
import org.apache.ibatis.session.Configuration;
import org.apache.ibatis.session.RowBounds;

/** 用真实 MyBatis 语句处理器和无数据库的 JDBC 替身检查实验探针边界。 */
public final class D1ProbeCheck {
    /** 无需构造检查器。 */
    private D1ProbeCheck() {
    }

    /**
     * 依次执行两类前置读、一条其他语句、一条登记后的读和一次线程外读取。
     * @param args 保留给 Java 启动入口
     */
    public static void main(String[] args) {
        var config = new Configuration();
        config.addInterceptor(new D1ReadProbe());
        String request = "com.voucherx.claim.ClaimRequestMapper.findById";
        String activity = "com.voucherx.activity.CouponActivityMapper.findClaimEntry";
        D1ReadProbe.observe(UUID.fromString("01800000-0000-4000-8000-000000000001"), () -> {
            query(config, request);
            query(config, activity);
            query(config, "com.voucherx.claim.ClaimRequestMapper.lockById");
            D1ReadProbe.endReads();
            query(config, request);
            return true;
        });
        query(config, activity);
    }

    /**
     * 让 MyBatis 调用替身 JDBC 的 execute，后者返回空结果。
     * @param config 安装实验探针的 MyBatis 配置
     * @param id 语句映射名
     */
    private static void query(Configuration config, String id) {
        var mapped = new MappedStatement.Builder(config, id, new StaticSqlSource(config, "SELECT 1"),
                SqlCommandType.SELECT).resultMaps(List.of()).build();
        var statement = config.newStatementHandler(null, mapped, null, RowBounds.DEFAULT, null,
                mapped.getBoundSql(null));
        var jdbc = (PreparedStatement) Proxy.newProxyInstance(D1ProbeCheck.class.getClassLoader(),
                new Class<?>[] { PreparedStatement.class }, (proxy, method, values) -> switch (method.getName()) {
                    case "execute", "getMoreResults" -> false;
                    case "getUpdateCount" -> -1;
                    case "getResultSet" -> null;
                    default -> throw new AssertionError(method.getName());
                });
        try {
            statement.query(jdbc, null);
        } catch (java.sql.SQLException failure) {
            throw new IllegalStateException(failure);
        }
    }
}
