package com.voucherx.common;

import java.sql.SQLException;

import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.dao.PessimisticLockingFailureException;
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
        for (Throwable cause = original(failure); cause != null; cause = cause.getCause()) {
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

    /**
     * 区分行锁等待超时、死锁等竞争与连接故障。
     *
     * @param failure 事务退出后报告的异常
     * @return 原始异常或 JDBC 错误码确认发生了锁竞争时为真
     */
    public static boolean isContention(RuntimeException failure) {
        for (Throwable cause = original(failure); cause != null; cause = cause.getCause()) {
            if (cause instanceof PessimisticLockingFailureException) {
                return true;
            }
            if (cause instanceof SQLException sql && (sql.getErrorCode() == 1205 || sql.getErrorCode() == 1213)) {
                return true;
            }
        }
        return false;
    }

    /**
     * 以 MySQL 1062 错误的索引名区分业务唯一键与其他键。
     *
     * @param duplicate 已确认回滚的重复键错误
     * @param indexName 迁移声明的唯一索引名
     * @return MySQL 报告的重复键命中指定索引时为真
     */
    public static boolean isDuplicateKey(DuplicateKeyException duplicate, String indexName) {
        for (Throwable cause = duplicate; cause != null; cause = cause.getCause()) {
            if (cause instanceof SQLException sql && sql.getErrorCode() == 1062 && sql.getMessage() != null) {
                String message = sql.getMessage();
                return message.endsWith("'" + indexName + "'") || message.endsWith("." + indexName + "'");
            }
        }
        return false;
    }

    /**
     * 取得事务回滚失败前触发回滚的原始异常。
     *
     * @param failure 事务退出后报告的异常
     * @return 最先发生的写入或读取异常，普通异常原样返回
     */
    private static Throwable original(RuntimeException failure) {
        if (failure instanceof TransactionSystemException transactionFailure) {
            return transactionFailure.getOriginalException();
        }
        return failure;
    }
}
