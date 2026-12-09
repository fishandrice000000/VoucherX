package com.bethere.messaging;

import java.sql.SQLException;
import javax.sql.DataSource;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.jdbc.autoconfigure.DataSourceAutoConfiguration;
import org.springframework.boot.jdbc.autoconfigure.DataSourceTransactionManagerAutoConfiguration;
import org.springframework.boot.jdbc.autoconfigure.JdbcTemplateAutoConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Primary;
import com.baomidou.mybatisplus.autoconfigure.MybatisPlusAutoConfiguration;
import io.micrometer.core.instrument.MeterRegistry;

/** 普通池注册后再发布默认业务数据源，让 MyBatis、JdbcClient 和事务管理器取得同一个路由实例。 */
@org.springframework.boot.context.properties.EnableConfigurationProperties(OrdinaryPoolSettings.class)
@AutoConfiguration(after = DataSourceAutoConfiguration.class, before = {
        DataSourceTransactionManagerAutoConfiguration.class,
        JdbcTemplateAutoConfiguration.class, MybatisPlusAutoConfiguration.class })
@ConditionalOnProperty(name = "bethere.background.mode", havingValue = "isolated")
public class ConsumerDatabaseConfiguration {
    /**
     * 将隔离订阅绑定到专池，保留普通业务使用的原始数据源。
     * @param ordinary Spring Boot 创建的主库普通池或组件测试的数据源
     * @param settings 各组的线程及连接预算
     * @param foreground 付款、回调的分池开关与预算
     * @param meters 物理连接池指标
     * @return 供所有默认数据库客户端注入的事务资源
     * @throws SQLException 普通池无法提供 JDBC 连接配置
     */
    @Bean
    @Primary
    ConsumerDataSource consumerDataSource(DataSource ordinary, ConsumerSettings settings,
            OrdinaryPoolSettings foreground, MeterRegistry meters)
            throws SQLException {
        return new ConsumerDataSource(ordinary, settings, foreground, meters);
    }
}
