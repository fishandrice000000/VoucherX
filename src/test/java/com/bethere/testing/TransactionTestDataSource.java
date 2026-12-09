package com.bethere.testing;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.SQLTransientConnectionException;
import java.util.concurrent.atomic.AtomicReference;

import org.springframework.jdbc.datasource.DelegatingDataSource;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import com.zaxxer.hikari.HikariDataSource;

/**
 * 在隔离 MySQL 测试中制造单次连接或提交确认故障。SQL 和事务由实际数据库执行。
 */
public final class TransactionTestDataSource extends DelegatingDataSource implements AutoCloseable {

    /** 由测试创建并关闭的普通连接池。 */
    private final HikariDataSource pool;

    /** 按测试调用线程累计成功借用次数，隔离并行的巡检和夹具事务。 */
    private final ThreadLocal<Long> borrows = ThreadLocal.withInitial(() -> 0L);

    /** 仅由下一次命中阶段的连接调用兑换的故障。 */
    private final AtomicReference<Fault> fault = new AtomicReference<>();

    /**
     * 包装隔离环境的 Hikari 连接池。
     *
     * @param pool 连接 Testcontainers MySQL 的真实池
     */
    public TransactionTestDataSource(HikariDataSource pool) {
        super(pool);
        this.pool = pool;
    }

    /**
     * 读取调用线程从本数据源成功取得连接的累计次数。
     * @return 当前线程在本数据源的借用次数
     */
    public long currentThreadBorrows() {
        return borrows.get();
    }

    /**
     * 设置单次故障，由下一个指定阶段消耗。
     *
     * @param next 要触发的故障，可用空值清除
     */
    public void faultOnNextTransaction(Fault next) {
        fault.set(next);
    }

    /**
     * 借用真实连接，并在测试指定时报告借连接失败或包装提交调用。
     *
     * @return 实际访问隔离 MySQL 的连接
     * @throws SQLException 测试注入了借连接失败，或真实连接池无法建立连接
     */
    @Override
    public Connection getConnection() throws SQLException {
        if (fault.compareAndSet(Fault.BORROW_UNAVAILABLE, null)) {
            throw new SQLTransientConnectionException("test connection unavailable", "08001");
        }
        Connection connection = super.getConnection();
        borrows.set(borrows.get() + 1);
        return (Connection) Proxy.newProxyInstance(Connection.class.getClassLoader(),
                new Class<?>[] { Connection.class },
                (proxy, method, arguments) -> invoke(connection, method, arguments));
    }

    /**
     * 在正常连接操作之外，模拟两种对应用表现相同的提交确认丢失。
     *
     * @param connection 底层真实连接
     * @param method 本次调用的 JDBC 方法
     * @param arguments 原方法参数
     * @return 底层原方法结果
     * @throws Throwable JDBC 报告的异常，或注入的提交确认丢失异常
     */
    private Object invoke(Connection connection, Method method, Object[] arguments) throws Throwable {
        if (method.getName().equals("rollback")
                && fault.compareAndSet(Fault.REPLAY_BORROW_UNAVAILABLE, Fault.BORROW_UNAVAILABLE)) {
            connection.rollback();
            return null;
        }
        if (method.getName().equals("commit") && !TransactionSynchronizationManager.isCurrentTransactionReadOnly()) {
            if (fault.compareAndSet(Fault.COMMITTED_WITHOUT_ACK, null)) {
                connection.commit();
                throw new SQLTransientConnectionException("test lost commit acknowledgement", "08006");
            }
            if (fault.compareAndSet(Fault.ROLLED_BACK_WITHOUT_ACK, null)) {
                connection.rollback();
                throw new SQLTransientConnectionException("test lost commit acknowledgement", "08006");
            }
        }
        try {
            return method.invoke(connection, arguments);
        } catch (InvocationTargetException failure) {
            throw failure.getCause();
        }
    }

    /**
     * 关闭测试所用的连接池。
     */
    @Override
    public void close() {
        pool.close();
    }

    /**
     * 用来区分主库实际结果及调用方可见结果的测试故障。
     */
    public enum Fault {
        /** 在发布事务借连接前发现主库不可用。 */
        BORROW_UNAVAILABLE,

        /** 实际回滚后，令紧随其后的同号复查借连接失败。 */
        REPLAY_BORROW_UNAVAILABLE,

        /** MySQL 实际提交，应用收到通信错误。 */
        COMMITTED_WITHOUT_ACK,

        /** MySQL 实际回滚，应用收到相同通信错误。 */
        ROLLED_BACK_WITHOUT_ACK
    }
}
