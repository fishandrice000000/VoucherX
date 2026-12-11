package com.bethere.eval;

import java.sql.Connection;
import java.sql.Statement;
import org.apache.ibatis.executor.statement.StatementHandler;
import org.apache.ibatis.plugin.*;
import org.apache.ibatis.reflection.SystemMetaObject;
import org.apache.ibatis.session.ResultHandler;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;

/** 记录已成功准备 JDBC 语句且进入真实 MyBatis 查询执行的前置读取。 */
@Component
@Profile("test")
@ConditionalOnProperty(name = "bethere.eval.probes", havingValue = "true")
@Intercepts({
        @Signature(type = StatementHandler.class, method = "prepare", args = { Connection.class, Integer.class }),
        @Signature(type = StatementHandler.class, method = "query", args = { Statement.class, ResultHandler.class })
})
final class ExperimentSql implements Interceptor {
    /** 当前试次的读取原因与证据记录器。 */
    private final ExperimentProbe probe;
    /** 允许正式入口实验用无语义注释绑定 MySQL 独立语句历史。 */
    private final boolean mysqlEntryTag;
    /** 提供给 MySQL SQL_TEXT 的范围标记。 */
    private static final String ENTRY_MARKER = "/* bt-final-entry */ ";

    /**
     * 注入当前试次探针。
     * @param probe 前置读取上下文
     * @param mysqlEntryTag 是否给入口查询增加 MySQL 识别标记
     */
    ExperimentSql(ExperimentProbe probe, @Value("${bethere.eval.mysql-entry-tag:false}") boolean mysqlEntryTag) {
        this.probe = probe;
        this.mysqlEntryTag = mysqlEntryTag;
    }

    /**
     * 只在入口查询准备时加识别标记，并在真实执行点记录 SQL。
     * @param call MyBatis 查询
     * @return 驱动读取的原结果
     * @throws Throwable SQL 执行或结果映射失败
     */
    @Override
    public Object intercept(Invocation call) throws Throwable {
        var sql = ((StatementHandler) call.getTarget()).getBoundSql();
        if ("prepare".equals(call.getMethod().getName())) {
            if (mysqlEntryTag && probe.inEntryRead() && !sql.getSql().startsWith(ENTRY_MARKER)) {
                SystemMetaObject.forObject(sql).setValue("sql", ENTRY_MARKER + sql.getSql());
            }
        } else {
            probe.sql(sql.getSql());
        }
        return call.proceed();
    }
}
