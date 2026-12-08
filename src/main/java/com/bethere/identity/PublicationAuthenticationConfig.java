package com.bethere.identity;

import java.nio.file.Path;
import java.util.List;

import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.env.Environment;
import org.springframework.web.servlet.handler.MappedInterceptor;

import com.bethere.identity.DevelopmentCredentials.Credential;

import io.micrometer.core.instrument.MeterRegistry;

/**
 * 为发布、购票和验票路由注册认证检查。预置凭据只在显式启用 dev 或 test 的配置环境中参与认证。
 */
@Configuration(proxyBeanMethods = false)
@EnableConfigurationProperties(DevelopmentCredentials.class)
public class PublicationAuthenticationConfig {

    /**
     * 由 Spring 注册开发身份认证配置。
     */
    public PublicationAuthenticationConfig() {
    }

    /**
     * 注册 MVC 拦截器。显式启用 test 配置和实验探针时，可附加本场文件中的观众和主办方身份。
     *
     * @param developmentCredentials 外部配置中预置的凭据和身份
     * @param environment 判断是否显式启用了 dev 或 test 的应用环境
     * @param meters 注册凭据查找计时器的指标目录
     * @return 注册到 MVC 并记录凭据查找耗时的身份检查拦截器
     */
    @Bean
    MappedInterceptor publicationAuthentication(DevelopmentCredentials developmentCredentials,
            Environment environment, MeterRegistry meters) {
        List<Credential> available = List.of();
        if (environment.matchesProfiles("dev", "test")) {
            available = developmentCredentials.credentials();
        }
        if (environment.matchesProfiles("test")
                && environment.getProperty("bethere.eval.probes", Boolean.class, false)) {
            String file = environment.getProperty("bethere.eval.credentials-file");
            if (file != null) {
                available = EvaluationCredentials.load(available, Path.of(file));
            }
        }
        return new MappedInterceptor(null,
                new PublicationAuthentication(available, meters.timer("bethere.auth.token.lookup")));
    }
}
