package com.bethere.mock;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.ConfigurationPropertiesScan;
import org.springframework.scheduling.annotation.EnableScheduling;

/** 启动拥有独立数据源、资金账本和 HTTP 回调调度的模拟支付渠道。 */
@SpringBootApplication
@ConfigurationPropertiesScan
@EnableScheduling
public class MockApplication {
    /**
     * 加载渠道配置并启动 HTTP 服务。
     * @param args Spring Boot 启动参数
     */
    public static void main(String[] args) {
        SpringApplication.run(MockApplication.class, args);
    }
}
