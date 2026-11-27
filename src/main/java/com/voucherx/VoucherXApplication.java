package com.voucherx;

import java.time.Clock;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.scheduling.annotation.EnableScheduling;

import com.voucherx.claim.ClaimProcessingProperties;
import com.voucherx.coupon.grant.GrantDeliveryProperties;
import com.voucherx.reservation.RedisClaimProperties;

/**
 * 启动 VoucherX 单体应用，并为 HTTP 入口提供统一的服务端时钟。
 */
@SpringBootApplication
@EnableConfigurationProperties({ ClaimProcessingProperties.class, RedisClaimProperties.class,
        GrantDeliveryProperties.class })
@EnableScheduling
public class VoucherXApplication {

    /**
     * 由 Spring 创建应用配置。
     */
    public VoucherXApplication() {
    }

    /**
     * 以命令行和外部配置启动 Web 应用。数据库迁移在应用启动期间执行。
     *
     * @param args 交给 Spring Boot 的启动参数
     */
    public static void main(String[] args) {
        SpringApplication.run(VoucherXApplication.class, args);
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
