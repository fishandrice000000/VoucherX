package com.voucherx.activity;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.sql.CallableStatement;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;

import org.apache.ibatis.type.BaseTypeHandler;
import org.apache.ibatis.type.JdbcType;

/**
 * 将活动窗口端点映射为精确到纳秒的 UTC 纪元秒数。数据库比较使用数值顺序，读回时恢复原时刻。
 */
public final class EpochInstantTypeHandler extends BaseTypeHandler<Instant> {

    /**
     * 由 MyBatis 按活动 Mapper 的映射配置创建。
     */
    public EpochInstantTypeHandler() {
    }

    /**
     * 以可精确保存九位小数的数值绑定窗口端点。
     *
     * @param statement 要执行的 SQL
     * @param index 端点参数位置，从一开始
     * @param value 规范化为 UTC 时刻的端点
     * @param jdbcType Mapper 指定的列类型
     * @throws SQLException JDBC 无法绑定该数值
     */
    @Override
    public void setNonNullParameter(PreparedStatement statement, int index, Instant value, JdbcType jdbcType)
            throws SQLException {
        BigDecimal seconds = BigDecimal.valueOf(value.getEpochSecond());
        statement.setBigDecimal(index, seconds.add(BigDecimal.valueOf(value.getNano(), 9)));
    }

    /**
     * 按列名还原窗口端点。
     *
     * @param rows 当前查询结果集
     * @param column 已映射的端点列名
     * @return 列中时刻，SQL NULL 时为空
     * @throws SQLException JDBC 无法读取该列
     */
    @Override
    public Instant getNullableResult(ResultSet rows, String column) throws SQLException {
        return decode(rows.getBigDecimal(column));
    }

    /**
     * 按列序号还原窗口端点。
     *
     * @param rows 当前查询结果集
     * @param index 端点列的位置，从一开始
     * @return 列中时刻，SQL NULL 时为空
     * @throws SQLException JDBC 无法读取该列
     */
    @Override
    public Instant getNullableResult(ResultSet rows, int index) throws SQLException {
        return decode(rows.getBigDecimal(index));
    }

    /**
     * 从 JDBC 输出参数读取同一格式的时刻。
     *
     * @param statement 已执行的 JDBC 调用
     * @param index 输出参数位置，从一开始
     * @return 输出时刻，SQL NULL 时为空
     * @throws SQLException JDBC 无法读取该参数
     */
    @Override
    public Instant getNullableResult(CallableStatement statement, int index) throws SQLException {
        return decode(statement.getBigDecimal(index));
    }

    /**
     * 将带小数的纪元秒拆成整秒和非负纳秒，保留纪元以前时刻的小数部分。
     *
     * @param value 数据库返回的纪元秒数，可为空
     * @return 完整的 UTC 时刻，输入为空时返回空
     */
    private Instant decode(BigDecimal value) {
        if (value == null) {
            return null;
        }
        BigDecimal seconds = value.setScale(0, RoundingMode.FLOOR);
        long nanos = value.subtract(seconds).movePointRight(9).longValueExact();
        return Instant.ofEpochSecond(seconds.longValueExact(), nanos);
    }
}
