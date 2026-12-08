package com.bethere.eval;

import java.sql.Statement;
import org.apache.ibatis.executor.statement.StatementHandler;
import org.apache.ibatis.plugin.*;
import org.apache.ibatis.session.ResultHandler;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;

/** 记录已成功准备 JDBC 语句且进入真实 MyBatis 查询执行的前置读取。 */
@Component
@Profile("test")
@ConditionalOnProperty(name = "bethere.eval.probes", havingValue = "true")
@Intercepts(@Signature(type = StatementHandler.class, method = "query", args = { Statement.class,
        ResultHandler.class }))
final class ExperimentSql implements Interceptor {
    /** 当前试次的读取原因与证据记录器。 */
    private final ExperimentProbe probe;

    /**
     * 注入当前试次探针。
     * @param probe 前置读取上下文
     */
    ExperimentSql(ExperimentProbe probe) {
        this.probe = probe;
    }

    /**
     * 在语句真实执行点记录当前 SQL，缓存与冷读合并不重复计数。
     * @param call MyBatis 查询
     * @return 驱动读取的原结果
     * @throws Throwable SQL 执行或结果映射失败
     */
    @Override
    public Object intercept(Invocation call) throws Throwable {
        probe.sql(((StatementHandler) call.getTarget()).getBoundSql().getSql());
        return call.proceed();
    }
}
