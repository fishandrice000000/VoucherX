package com.bethere.common;

import java.nio.charset.StandardCharsets;
import java.sql.CallableStatement;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;

import org.apache.ibatis.type.BaseTypeHandler;
import org.apache.ibatis.type.JdbcType;

/**
 * 用主办方原请求号的 UTF-8 字节访问二进制列，使验票和发布均按区分大小写的原值查回。
 */
public final class Utf8RequestNoTypeHandler extends BaseTypeHandler<String> {

    /**
     * 由 MyBatis 按场次或验票 Mapper 的映射配置创建。
     */
    public Utf8RequestNoTypeHandler() {
    }

    /**
     * 将已校验的原请求号编码后作为二进制参数发送给主库。
     *
     * @param statement 要执行的 SQL
     * @param index 原号参数位置，从一开始
     * @param value 调用方提供的原发布号
     * @param jdbcType Mapper 指定的列类型
     * @throws SQLException JDBC 无法绑定二进制参数
     */
    @Override
    public void setNonNullParameter(PreparedStatement statement, int index, String value, JdbcType jdbcType)
            throws SQLException {
        statement.setBytes(index, value.getBytes(StandardCharsets.UTF_8));
    }

    /**
     * 按列名读回原请求号。
     *
     * @param rows 当前查询结果集
     * @param column 原号列名
     * @return 解码后的请求号，SQL NULL 时为空
     * @throws SQLException JDBC 无法读取该列
     */
    @Override
    public String getNullableResult(ResultSet rows, String column) throws SQLException {
        return decode(rows.getBytes(column));
    }

    /**
     * 按列序号读回原请求号。
     *
     * @param rows 当前查询结果集
     * @param index 原号列的位置，从一开始
     * @return 解码后的请求号，SQL NULL 时为空
     * @throws SQLException JDBC 无法读取该列
     */
    @Override
    public String getNullableResult(ResultSet rows, int index) throws SQLException {
        return decode(rows.getBytes(index));
    }

    /**
     * 从 JDBC 输出参数读取原发布号。
     *
     * @param statement 已执行的 JDBC 调用
     * @param index 输出参数位置，从一开始
     * @return 解码后的请求号，SQL NULL 时为空
     * @throws SQLException JDBC 无法读取该参数
     */
    @Override
    public String getNullableResult(CallableStatement statement, int index) throws SQLException {
        return decode(statement.getBytes(index));
    }

    /**
     * 将数据库返回的 UTF-8 字节恢复为原请求号。
     *
     * @param bytes 数据库的二进制值，可为空
     * @return 原请求号，输入为空时返回空
     */
    private String decode(byte[] bytes) {
        return bytes == null ? null : new String(bytes, StandardCharsets.UTF_8);
    }
}
