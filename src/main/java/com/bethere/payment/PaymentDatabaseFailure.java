package com.bethere.payment;

import com.bethere.common.MySqlFailures;
import java.sql.SQLException;
import java.sql.SQLTransientConnectionException;
import org.springframework.jdbc.CannotGetJdbcConnectionException;
import org.springframework.transaction.CannotCreateTransactionException;
import org.springframework.transaction.TransactionSystemException;
import org.springframework.transaction.UnexpectedRollbackException;

/** 根据 Spring 和 JDBC 的失败信号区分未执行、已回滚和提交结果不确定。 */
final class PaymentDatabaseFailure {
    /** 支付入口共用的异常分类。 */
    private PaymentDatabaseFailure() {
    }

    /**
     * 只有借用连接阶段可证未进入数据库事务时，才报告准备池忙。
     * @param failure Spring 抛出的异常
     * @return 本次借连接失败时为真
     */
    static boolean cannotBorrow(RuntimeException failure) {
        return (failure instanceof CannotCreateTransactionException
                || failure instanceof CannotGetJdbcConnectionException) && connectionFailure(failure);
    }

    /**
     * 识别可确认未执行、已回滚的事务。回滚本身失败时仍需核实提交结果。
     * @param failure 裁决事务的退出异常
     * @return 另一个执行者可安全地只重做平台裁决时为真
     */
    static boolean rolledBack(RuntimeException failure) {
        return cannotBorrow(failure) || failure instanceof UnexpectedRollbackException
                || (!(failure instanceof TransactionSystemException) && MySqlFailures.isContention(failure));
    }

    /**
     * 判别可按数据库结果不确定处理的异常，保留回滚失败前遇到的非数据库错误。
     * @param failure 本次确认或查读异常
     * @return 应用异常链表明数据库暂时无法给出可靠结论时为真
     */
    static boolean uncertain(RuntimeException failure) {
        if (failure instanceof TransactionSystemException tx && tx.getApplicationException() != null) {
            return tx.getApplicationException() instanceof RuntimeException original
                    && (MySqlFailures.isTemporary(original) || connectionFailure(original));
        }
        return MySqlFailures.isTemporary(failure) || connectionFailure(failure);
    }

    /**
     * Hikari 连接池用临时连接异常报告取池超时，MySQL 用 08 类 SQL 状态报告连接失败。
     * @param failure 待遍历的数据库异常链
     * @return 明确属于连接故障时为真
     */
    private static boolean connectionFailure(Throwable failure) {
        for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
            if (cause instanceof SQLTransientConnectionException
                    || (cause instanceof SQLException sql && sql.getSQLState() != null
                            && sql.getSQLState().startsWith("08"))) {
                return true;
            }
        }
        return false;
    }
}
