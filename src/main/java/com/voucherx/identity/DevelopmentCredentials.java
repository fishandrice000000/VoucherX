package com.voucherx.identity;

import java.util.HashSet;
import java.util.List;
import java.util.Set;

import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * 从外部配置读取可绑定到账号角色的开发凭据，运行时由当前配置环境决定是否启用。
 *
 * @param credentials 本地开发或测试配置的凭据列表，缺省时为空
 */
@ConfigurationProperties("voucherx.dev-auth")
public record DevelopmentCredentials(List<Credential> credentials) {

    /**
     * 保存不可变的凭据列表，并拒绝有多重归属的同一个令牌。
     *
     * @param credentials 外部配置读取的凭据列表，可为空
     */
    public DevelopmentCredentials {
        credentials = credentials == null ? List.of() : List.copyOf(credentials);
        Set<String> tokens = new HashSet<>();
        for (Credential credential : credentials) {
            if (!tokens.add(credential.token())) {
                throw new IllegalArgumentException("开发环境中的令牌必须唯一");
            }
        }
    }

    /**
     * 可用于定位认证主体类别的开发令牌。
     *
     * @param token 调用方提供的 Bearer 令牌
     * @param role 该凭据代表的角色
     * @param merchantId 商家角色绑定的已知商家 ID，普通用户为空
     * @param userId 抢券用户绑定的已有账号，商家凭据为空
     */
    public record Credential(String token, Role role, Long merchantId, Long userId) {

        /**
         * 拒绝空令牌、缺少角色或与角色不匹配的商家绑定。
         *
         * @param token 外部配置中的 Bearer 令牌
         * @param role 外部配置中的主体角色
         * @param merchantId 该角色绑定的商家 ID，可为空
         * @param userId 该角色绑定的抢券用户 ID，可为空
         * @throws IllegalArgumentException 令牌、角色或身份绑定非法
         */
        public Credential {
            if (token == null || token.isBlank() || role == null) {
                throw new IllegalArgumentException("开发凭据需要非空令牌及角色");
            }
            if (role == Role.MERCHANT && (merchantId == null || merchantId <= 0)) {
                throw new IllegalArgumentException("商家凭据需要正整数商家编号");
            }
            if (userId != null && (role != Role.USER || userId <= 0)) {
                throw new IllegalArgumentException("抢券凭据需要普通用户角色和正整数账号");
            }
            if (role == Role.USER && merchantId != null) {
                throw new IllegalArgumentException("普通用户凭据不能绑定商家编号");
            }
        }
    }

    /**
     * 第一批发布入口识别的两类主体。
     */
    public enum Role {
        /** 可按凭据绑定的商家编号发布活动。 */
        MERCHANT,

        /** 完成了认证的普通用户，没有商家发布权限。 */
        USER
    }
}
