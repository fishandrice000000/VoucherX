package com.voucherx.common;

import java.sql.SQLException;

import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.dao.RecoverableDataAccessException;
import org.springframework.dao.TransientDataAccessException;
import org.springframework.transaction.CannotCreateTransactionException;
import org.springframework.transaction.TransactionSystemException;
import org.springframework.transaction.TransactionTimedOutException;

/**
 * 识别 MySQL 和 Spring 报告的数据库故障。调用者根据事务阶段决定是否可以重试原操作。
 */
public final class MySqlFailures {

    /**
     * 分类方法直接使用事务报告的异常。
     */
    private MySqlFailures() {
    }

    /**
     * 从 Spring 事务异常取回最先发生的错误，再识别临时数据访问故障和 JDBC 连接错误。
     * 回滚失败时，Spring 会单独记录原始业务异常并把它保存在事务异常中。
     *
     * @param failure 事务退出后报告的异常
     * @return 首因或其异常链表明数据库暂时不可用时为真
     */
    public static boolean isTemporary(RuntimeException failure) {
        Throwable original = failure instanceof TransactionSystemException transactionFailure
                ? transactionFailure.getOriginalException()
                : failure;
        for (Throwable cause = original; cause != null; cause = cause.getCause()) {
            if (cause instanceof TransientDataAccessException || cause instanceof RecoverableDataAccessException
                    || cause instanceof DataAccessResourceFailureException
                    || cause instanceof CannotCreateTransactionException
                    || cause instanceof TransactionTimedOutException) {
                return true;
            }
            if (cause instanceof SQLException sql) {
                String sqlState = sql.getSQLState();
                if (sqlState != null && sqlState.startsWith("08")) {
                    return true;
                }
            }
        }
        return false;
    }
}
