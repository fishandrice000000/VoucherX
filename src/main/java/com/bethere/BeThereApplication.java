package com.bethere;

import java.time.Clock;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import com.bethere.purchase.PurchaseProcessingProperties;
import com.bethere.purchase.RegistrationSettings;
import com.bethere.order.lock.LockDeliveryProperties;
import com.bethere.messaging.ConsumerSettings;
import com.bethere.reservation.RedisPurchaseProperties;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;
import org.springframework.scheduling.annotation.EnableScheduling;

/**
 * 启动 BeThere 单体应用，并为 HTTP 入口提供统一的服务端时钟。
 */
@EnableConfigurationProperties({ RegistrationSettings.class, PurchaseProcessingProperties.class,
        LockDeliveryProperties.class,
        RedisPurchaseProperties.class, ConsumerSettings.class })
@SpringBootApplication
@EnableScheduling
public class BeThereApplication {

    /**
     * 由 Spring 创建应用配置。
     */
    public BeThereApplication() {
    }

    /**
     * 以命令行和外部配置启动 Web 应用。数据库迁移在应用启动期间执行。
     *
     * @param args 交给 Spring Boot 的启动参数
     */
    public static void main(String[] args) {
        SpringApplication.run(BeThereApplication.class, args);
    }

    /**
     * 提供入口记录到达时刻所用的 UTC 时钟。
     *
     * @return 读取系统时间的时钟
     */
    @Bean
    Clock serverClock() {
        return Clock.systemUTC();
    }
}
