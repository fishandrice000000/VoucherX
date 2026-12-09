package com.bethere.checkin;

import java.sql.SQLException;

import javax.sql.DataSource;

import org.apache.ibatis.session.SqlSessionFactory;
import org.mybatis.spring.SqlSessionTemplate;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.jdbc.DataSourceBuilder;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.io.ClassPathResource;
import org.springframework.jdbc.datasource.DelegatingDataSource;
import org.springframework.jdbc.support.JdbcTransactionManager;

import com.baomidou.mybatisplus.core.MybatisConfiguration;
import com.baomidou.mybatisplus.spring.MybatisSqlSessionFactoryBean;
import com.bethere.common.MySqlPoolTimeouts;
import com.zaxxer.hikari.HikariDataSource;

/**
 * 验票从专用池访问同一主库。专用数据源和事务管理器仅在显式绑定时使用，应用默认数据源负责 Flyway 与普通业务。
 */
@Configuration(proxyBeanMethods = false)
@EnableConfigurationProperties(CheckInDatabaseProperties.class)
class CheckInDatabaseConfig {

    /** 由 Spring 创建验票数据库配置。 */
    CheckInDatabaseConfig() {
    }

    /**
     * 复用已有主库地址与凭据。按配置维持专池的空闲连接。物理连接异步创建，冷池借用也遵守独立预算。
     *
     * @param ordinary 普通业务实际使用的数据源，提供生效的 JDBC 地址与凭据
     * @param properties 验票独立预算和等待上限
     * @param shared 评测时是否让验票借用同一个普通池
     * @return 验票实际使用的连接来源
     * @throws SQLException 普通数据源没有可读取的 Hikari 连接配置
     */
    @Bean(defaultCandidate = false)
    DataSource checkinDataSource(DataSource ordinary, CheckInDatabaseProperties properties,
            @Value("${bethere.check-in.datasource.shared:false}") boolean shared) throws SQLException {
        if (shared) {
            return new DelegatingDataSource(ordinary);
        }
        HikariDataSource primary = ordinary.unwrap(HikariDataSource.class);
        HikariDataSource pool = DataSourceBuilder.derivedFrom(primary).type(HikariDataSource.class).build();
        pool.setDataSourceProperties(primary.getDataSourceProperties());
        pool.addDataSourceProperty("connectionAttributes", "bt_pool:checkin");
        pool.setPoolName("bethere-checkin");
        pool.setMaximumPoolSize(properties.maximumPoolSize());
        pool.setMinimumIdle(properties.minimumIdle());
        pool.setInitializationFailTimeout(-1);
        pool.setConnectionTimeout(properties.connectionTimeout().toMillis());
        pool.setValidationTimeout(Math.min(1_000, properties.connectionTimeout().toMillis()));
        pool.setConnectionInitSql("SET SESSION innodb_lock_wait_timeout = " + properties.lockWaitSeconds());
        int timeoutMillis = properties.databaseTimeoutSeconds() * 1000;
        MySqlPoolTimeouts.apply(pool, timeoutMillis, timeoutMillis);
        return pool;
    }

    /**
     * 使用验票连接处理验票查询、验票写入和唯一键冲突后的新事务。
     *
     * @param dataSource 验票专用数据源
     * @return 转译验票 JDBC 事务异常的管理器
     */
    @Bean(defaultCandidate = false)
    JdbcTransactionManager checkinTransactionManager(@Qualifier("checkinDataSource") DataSource dataSource) {
        return new JdbcTransactionManager(dataSource);
    }

    /**
     * 注册只装载验票 SQL 的 Mapper，为 SQL 设置查询上限并绑定专用池。
     *
     * @param dataSource 验票专用数据源
     * @param properties 验票 SQL 的执行时限
     * @return 通过专用会话访问验票 SQL 的 Mapper
     * @throws Exception 验票 Mapper 映射或会话工厂无法建立
     */
    @Bean
    CheckInMapper checkinMapper(@Qualifier("checkinDataSource") DataSource dataSource,
            CheckInDatabaseProperties properties) throws Exception {
        var configuration = new MybatisConfiguration();
        configuration.setDefaultStatementTimeout(properties.databaseTimeoutSeconds());
        var factoryBean = new MybatisSqlSessionFactoryBean();
        factoryBean.setDataSource(dataSource);
        factoryBean.setConfiguration(configuration);
        factoryBean.setMapperLocations(new ClassPathResource("checkin/CheckInMapper.xml"));
        SqlSessionFactory factory = factoryBean.getObject();
        return new SqlSessionTemplate(factory).getMapper(CheckInMapper.class);
    }
}
