package com.bethere.messaging;

import java.sql.SQLException;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.function.Supplier;
import javax.sql.DataSource;
import org.springframework.boot.jdbc.DataSourceBuilder;
import org.springframework.jdbc.datasource.lookup.AbstractRoutingDataSource;
import com.zaxxer.hikari.HikariDataSource;
import com.zaxxer.hikari.metrics.micrometer.MicrometerMetricsTrackerFactory;
import io.micrometer.core.instrument.MeterRegistry;

/** 平台 SQL 和事务管理器共用此资源键，物理连接在事务第一次借用时按交付入口选定。 */
public final class ConsumerDataSource extends AbstractRoutingDataSource implements AutoCloseable {
    /** 当前 SDK 交付的标签，HTTP 和定时线程默认使用普通池。 */
    private static final ThreadLocal<String> DELIVERY = new ThreadLocal<>();
    /** 本路由负责关闭的三个物理池。 */
    private final Map<String, HikariDataSource> pools = new LinkedHashMap<>();

    /**
     * 复用普通池的主库地址、驱动参数、借用与行锁超时，分别设置三个专池预算。
     * @param ordinary Flyway 与 HTTP 使用的物理数据源
     * @param settings 三个标签的独立预算
     * @param meters 接收各物理池 Hikari 指标的注册表
     * @throws SQLException 普通数据源无法展开为 Hikari 池
     */
    ConsumerDataSource(DataSource ordinary, ConsumerSettings settings, MeterRegistry meters) throws SQLException {
        HikariDataSource primary = ordinary.unwrap(HikariDataSource.class);
        for (String tag : ConsumerSettings.TAGS) {
            var budget = settings.lane(tag);
            var pool = DataSourceBuilder.derivedFrom(primary).type(HikariDataSource.class).build();
            String name = ConsumerSettings.name(tag);
            pool.setDataSourceProperties(primary.getDataSourceProperties());
            pool.addDataSourceProperty("connectionAttributes", "bt_pool:" + name);
            pool.setPoolName("bethere-" + name);
            pool.setMaximumPoolSize(budget.maximumPoolSize());
            pool.setMinimumIdle(budget.minimumIdle());
            pool.setConnectionTimeout(primary.getConnectionTimeout());
            pool.setValidationTimeout(primary.getValidationTimeout());
            pool.setInitializationFailTimeout(primary.getInitializationFailTimeout());
            pool.setConnectionInitSql(primary.getConnectionInitSql());
            pool.setMetricsTrackerFactory(new MicrometerMetricsTrackerFactory(meters));
            pools.put(tag, pool);
        }
        setDefaultTargetDataSource(ordinary);
        setTargetDataSources(new LinkedHashMap<>(pools));
        setLenientFallback(false);
    }

    /**
     * 在进入应用事务前记录标签，返回或抛异常时还原线程。
     * @param <T> 回调返回类型
     * @param tag 已核实的隔离订阅标签
     * @param handler 同步执行业务裁决
     * @return 处理器的交付结果
     */
    public static <T> T deliver(String tag, Supplier<T> handler) {
        String previous = DELIVERY.get();
        DELIVERY.set(tag);
        try {
            return handler.get();
        } finally {
            if (previous == null) {
                DELIVERY.remove();
            } else {
                DELIVERY.set(previous);
            }
        }
    }

    /** @return 当前回调标签，普通业务线程返回空以选取普通池 */
    @Override
    protected Object determineCurrentLookupKey() {
        return DELIVERY.get();
    }

    /** 关闭本实例创建的专用连接，普通池的生命周期由 Spring 管理。 */
    @Override
    public void close() {
        pools.values().forEach(HikariDataSource::close);
    }
}
