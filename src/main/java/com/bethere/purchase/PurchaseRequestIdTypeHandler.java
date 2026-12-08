package com.bethere.purchase;

import java.nio.ByteBuffer;
import java.sql.CallableStatement;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.UUID;

import org.apache.ibatis.type.BaseTypeHandler;
import org.apache.ibatis.type.JdbcType;

/**
 * 申请号的 MyBatis 映射。先写 UUID 高 64 位，再写低 64 位，两段均按大端字节序。申请主键与来源订单沿用同一编码。
 */
public final class PurchaseRequestIdTypeHandler extends BaseTypeHandler<UUID> {

    /**
     * 供 MyBatis 创建申请号字段的处理器。
     */
    public PurchaseRequestIdTypeHandler() {
    }

    /**
     * 绑定完整 UUID 的 16 个字节。
     *
     * @param statement 要执行的 SQL
     * @param index 参数位置，从一开始
     * @param value 客户端保存的原申请号
     * @param jdbcType Mapper 指定的二进制参数类型
     * @throws SQLException JDBC 无法绑定二进制参数
     */
    @Override
    public void setNonNullParameter(PreparedStatement statement, int index, UUID value, JdbcType jdbcType)
            throws SQLException {
        byte[] encoded = ByteBuffer.allocate(16)
                .putLong(value.getMostSignificantBits())
                .putLong(value.getLeastSignificantBits())
                .array();
        statement.setBytes(index, encoded);
    }

    /**
     * 按列名读回原申请号。
     *
     * @param rows 当前查询结果集
     * @param column 申请号所在的列名
     * @return 原申请号，SQL NULL 时为空
     * @throws SQLException JDBC 读取失败或该列长度不符合申请号编码
     */
    @Override
    public UUID getNullableResult(ResultSet rows, String column) throws SQLException {
        return decode(rows.getBytes(column));
    }

    /**
     * 按列位置读回原申请号。
     *
     * @param rows 当前查询结果集
     * @param index 申请号列的位置，从一开始
     * @return 原申请号，SQL NULL 时为空
     * @throws SQLException JDBC 读取失败或该列长度不符合申请号编码
     */
    @Override
    public UUID getNullableResult(ResultSet rows, int index) throws SQLException {
        return decode(rows.getBytes(index));
    }

    /**
     * 从 JDBC 输出参数读回原申请号。
     *
     * @param statement 已执行的 JDBC 调用
     * @param index 输出参数的位置，从一开始
     * @return 原申请号，SQL NULL 时为空
     * @throws SQLException JDBC 读取失败或参数长度不符合申请号编码
     */
    @Override
    public UUID getNullableResult(CallableStatement statement, int index) throws SQLException {
        return decode(statement.getBytes(index));
    }

    /**
     * 按存储顺序拆回 UUID 的高位和低位。
     *
     * @param encoded 数据库的申请号字节，可为空
     * @return 具有原位序的 UUID，输入为空时返回空
     * @throws SQLException 数据存在但字节数不是 16
     */
    private UUID decode(byte[] encoded) throws SQLException {
        if (encoded == null) {
            return null;
        }
        if (encoded.length != 16) {
            throw new SQLException("主库申请号应有 16 个字节");
        }
        ByteBuffer buffer = ByteBuffer.wrap(encoded);
        return new UUID(buffer.getLong(), buffer.getLong());
    }
}
