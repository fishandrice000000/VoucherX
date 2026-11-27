package com.voucherx.common;

import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.util.StringJoiner;

import com.zaxxer.hikari.HikariDataSource;

/** 让池的网络超时配置覆盖 MySQL JDBC URL 查询部分的超时参数。 */
public final class MySqlPoolTimeouts {

    /** 超时工具直接操作待启动的 Hikari 池。 */
    private MySqlPoolTimeouts() {
    }

    /**
     * 设置驱动的连接与读写超时，并保留主库地址、库名和其他 JDBC URL 参数的原始编码。
     *
     * @param pool 尚未启动的 MySQL 连接池
     * @param connectMillis Driver 建立 TCP 连接的超时毫秒数
     * @param socketMillis Driver 等待网络读写的超时毫秒数
     * @throws IllegalArgumentException 配置未给出正的超时
     */
    public static void apply(HikariDataSource pool, int connectMillis, int socketMillis) {
        if (connectMillis < 1 || socketMillis < 1) {
            throw new IllegalArgumentException("MySQL 网络超时须为正数");
        }
        String url = pool.getJdbcUrl();
        int query = url == null ? -1 : url.indexOf('?');
        if (query >= 0) {
            StringJoiner options = new StringJoiner("&");
            for (String parameter : url.substring(query + 1).split("&")) {
                String key = URLDecoder.decode(parameter.split("=", 2)[0], StandardCharsets.UTF_8).trim();
                if (!key.equalsIgnoreCase("connectTimeout") && !key.equalsIgnoreCase("socketTimeout")
                        && !parameter.isBlank()) {
                    options.add(parameter);
                }
            }
            String base = url.substring(0, query);
            pool.setJdbcUrl(options.length() == 0 ? base : base + "?" + options);
        }
        // Connector/J 按字符串读取 DriverManager 属性。
        pool.addDataSourceProperty("connectTimeout", Integer.toString(connectMillis));
        pool.addDataSourceProperty("socketTimeout", Integer.toString(socketMillis));
    }
}
