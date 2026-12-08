package com.bethere.purchase;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

import org.apache.ibatis.executor.Executor;
import org.apache.ibatis.mapping.MappedStatement;
import org.apache.ibatis.plugin.Interceptor;
import org.apache.ibatis.plugin.Intercepts;
import org.apache.ibatis.plugin.Invocation;
import org.apache.ibatis.plugin.Signature;
import org.apache.ibatis.session.ResultHandler;
import org.apache.ibatis.session.RowBounds;

/**
 * 给组件测试在指定真实 Mapper 语句前后留同步点，测试故障退出后清除钩子。
 */
@Intercepts({
        @Signature(type = Executor.class, method = "query", args = { MappedStatement.class, Object.class,
                RowBounds.class, ResultHandler.class }),
        @Signature(type = Executor.class, method = "update", args = { MappedStatement.class, Object.class })
})
final class PurchaseSqlProbe implements Interceptor {

    /** 每个测试按 Mapper 语句的全限定名登记同步操作。 */
    private final Map<String, Hook> hooks = new ConcurrentHashMap<>();

    /**
     * 创建仅供隔离组件测试注入的 MyBatis 拦截器。
     */
    PurchaseSqlProbe() {
    }

    /**
     * 注册一个针对真实 SQL 执行的同步点或受控读取错误。
     *
     * @param mapper 声明语句的 Mapper 接口
     * @param statementId Mapper 方法名
     * @param hook 执行语句前后由测试控制的操作
     */
    void on(Class<?> mapper, String statementId, Hook hook) {
        hooks.put(mapper.getName() + "." + statementId, hook);
    }

    /**
     * 恢复下一用例的普通 Mapper 执行路径。
     */
    void clear() {
        hooks.clear();
    }

    /**
     * 无探针时直接执行真实语句。注册探针时由测试在调用前或调用后安排同步动作。
     *
     * @param invocation MyBatis 对真实执行器的一次调用
     * @return 原语句或受控错误场景的结果
     * @throws Throwable JDBC、MyBatis 或测试同步点报告的失败
     */
    @Override
    public Object intercept(Invocation invocation) throws Throwable {
        MappedStatement statement = (MappedStatement) invocation.getArgs()[0];
        Hook hook = hooks.get(statement.getId());
        if (hook != null) {
            return hook.run(invocation);
        }
        return invocation.proceed();
    }

    /**
     * 一条生产 Mapper 语句在组件测试中经过的同步操作。
     */
    @FunctionalInterface
    interface Hook {

        /**
         * 围绕真实 SQL 调用运行一次测试动作。
         *
         * @param invocation 原语句调用
         * @return 继续交给 MyBatis 的结果
         * @throws Throwable 语句或测试同步动作执行失败
         */
        Object run(Invocation invocation) throws Throwable;
    }
}
