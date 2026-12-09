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
    /** 用户付款、查关单与退款恢复的独立业务键。 */
    public static final String PAYMENT = "payment";
    /** 渠道通知持久收悉的独立业务键。 */
    public static final String CALLBACK = "callback";
    /** 进入事务前选择并在工作结束时复原的业务键。 */
    private static final ThreadLocal<String> DELIVERY = new ThreadLocal<>();
    /** 本路由负责关闭的 MQ、付款与回调物理池。 */
    private final Map<String, HikariDataSource> pools = new LinkedHashMap<>();

    /**
     * 复用普通池的主库地址、驱动参数、借用与行锁超时，分别设置三个专池预算。
     * @param ordinary Flyway 与 HTTP 使用的物理数据源
     * @param settings 三个标签的独立预算
     * @param foreground 普通业务分池开关和预算
     * @param meters 接收各物理池 Hikari 指标的注册表
     * @throws SQLException 普通数据源无法展开为 Hikari 池
     */
    ConsumerDataSource(DataSource ordinary, ConsumerSettings settings, OrdinaryPoolSettings foreground,
            MeterRegistry meters) throws SQLException {
        HikariDataSource primary = ordinary.unwrap(HikariDataSource.class);
        for (String tag : ConsumerSettings.TAGS) {
            var budget = settings.lane(tag);
            pools.put(tag, createPool(primary, ConsumerSettings.name(tag), budget.minimumIdle(),
                    budget.maximumPoolSize(), meters));
        }
        if (foreground.split()) {
            pools.put(PAYMENT, createPool(primary, PAYMENT, foreground.payment().minimumIdle(),
                    foreground.payment().maximumPoolSize(), meters));
            pools.put(CALLBACK, createPool(primary, CALLBACK, foreground.callback().minimumIdle(),
                    foreground.callback().maximumPoolSize(), meters));
        }
        setDefaultTargetDataSource(ordinary);
        setTargetDataSources(new LinkedHashMap<>(pools));
        setLenientFallback(false);
    }

    /**
     * 从同一主库派生连接池并安装可区分物理会话的连接属性与计量。
     * @param primary 已绑定连接参数的购票池
     * @param name 归档和 MySQL 会话使用的业务名
     * @param minimum 空闲目标
     * @param maximum 连接上限
     * @param meters 物理池指标的注册表
     * @return 由本路由关闭的独立连接池
     */
    private static HikariDataSource createPool(HikariDataSource primary, String name, int minimum, int maximum,
            MeterRegistry meters) {
        var pool = DataSourceBuilder.derivedFrom(primary).type(HikariDataSource.class).build();
        pool.setDataSourceProperties(primary.getDataSourceProperties());
        pool.addDataSourceProperty("connectionAttributes", "bt_pool:" + name);
        pool.setPoolName("bethere-" + name);
        pool.setMaximumPoolSize(maximum);
        pool.setMinimumIdle(minimum);
        pool.setConnectionTimeout(primary.getConnectionTimeout());
        pool.setValidationTimeout(primary.getValidationTimeout());
        pool.setInitializationFailTimeout(primary.getInitializationFailTimeout());
        pool.setConnectionInitSql(primary.getConnectionInitSql());
        pool.setMetricsTrackerFactory(new MicrometerMetricsTrackerFactory(meters));
        return pool;
    }

    /**
     * 在当前执行线程以付款池身份运行恢复工作，异常时也归还路由上下文。
     * @param task 当前线程同步完成的查关单、补投或退款工作
     */
    public static void paymentRecovery(Runnable task) {
        deliver(PAYMENT, () -> {
            task.run();
            return null;
        });
    }

    /**
     * 在进入应用事务前记录标签，返回或抛异常时还原线程。
     * @param <T> 回调返回类型
     * @param tag 在业务入口确定的订阅标签或普通业务键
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
        String key = DELIVERY.get();
        if ((PAYMENT.equals(key) || CALLBACK.equals(key)) && !pools.containsKey(key)) {
            return null;
        }
        return key;
    }

    /** 关闭本实例创建的专用连接，普通池的生命周期由 Spring 管理。 */
    @Override
    public void close() {
        pools.values().forEach(HikariDataSource::close);
    }
}
