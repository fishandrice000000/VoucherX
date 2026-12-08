package com.bethere.common;

import org.springframework.beans.factory.config.BeanPostProcessor;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.env.Environment;

import com.zaxxer.hikari.HikariDataSource;

/** 在 Spring Boot 创建的普通连接池首次建连前应用 MySQL 网络等待上限。 */
@Configuration(proxyBeanMethods = false)
class OrdinaryDatabaseConfig {

    /** 由 Spring 注册普通池的网络限时配置。 */
    OrdinaryDatabaseConfig() {
    }

    /**
     * 在数据源完成 Spring 属性绑定后设置其 MySQL 驱动超时。
     *
     * @param environment 普通池的建连和网络读写配置
     * @param probes 评测显式启动时存在的连接借还探针
     * @return 仅调整默认 Hikari 数据源的后处理器
     */
    @Bean
    static BeanPostProcessor ordinaryMySqlTimeouts(Environment environment, ObjectProvider<PoolLeaseProbe> probes) {
        int minimum = environment.getRequiredProperty("spring.datasource.hikari.minimum-idle", Integer.class);
        int maximum = environment.getRequiredProperty("spring.datasource.hikari.maximum-pool-size", Integer.class);
        if (minimum < 0 || maximum < 1 || minimum > maximum) {
            throw new IllegalArgumentException(
                    "spring.datasource.hikari.minimum-idle 须在 0 与 spring.datasource.hikari.maximum-pool-size 之间且最大连接数为正");
        }
        int connect = environment.getRequiredProperty("bethere.database.ordinary.connect-timeout-millis",
                Integer.class);
        int socket = environment.getRequiredProperty("bethere.database.ordinary.socket-timeout-millis", Integer.class);
        return new BeanPostProcessor() {

            /**
             * 在默认 Hikari 池开始供 Flyway 和普通 Mapper 借用前设置驱动超时。
             *
             * @param bean 已完成属性绑定的 Bean
             * @param beanName Bean 在应用中的名称
             * @return 保留同一数据源实例，启动后按新超时建连
             */
            @Override
            public Object postProcessBeforeInitialization(Object bean, String beanName) {
                if ("dataSource".equals(beanName) && bean instanceof HikariDataSource pool) {
                    MySqlPoolTimeouts.apply(pool, connect, socket);
                }
                return bean;
            }

            /**
             * 评测启用时为普通池和独立验票池安装借还计量。
             * @param bean 已完成初始化的数据源
             * @param beanName 数据源名称
             * @return 保持池类型的代理或原数据源
             */
            @Override
            public Object postProcessAfterInitialization(Object bean, String beanName) {
                if (bean instanceof HikariDataSource pool
                        && ("dataSource".equals(beanName) || "checkinDataSource".equals(beanName))) {
                    PoolLeaseProbe probe = probes.getIfAvailable();
                    if (probe != null) {
                        return probe.instrument(pool, "checkinDataSource".equals(beanName));
                    }
                }
                return bean;
            }
        };
    }
}
