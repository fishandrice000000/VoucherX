package com.bethere.identity;

import java.util.HashSet;
import java.util.List;
import java.util.Set;

import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * 从外部配置读取可绑定到账号角色的开发凭据，运行时由当前配置环境决定是否启用。
 *
 * @param credentials 本地开发或测试配置的凭据列表，缺省时为空
 */
@ConfigurationProperties("bethere.dev-auth")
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
     * @param organizerId 主办方角色绑定的已知主办方 ID，普通用户为空
     * @param userId 购票用户绑定的已有账号，主办方凭据为空
     */
    public record Credential(String token, Role role, Long organizerId, Long userId) {

        /**
         * 拒绝空令牌、缺少角色或与角色不匹配的主办方绑定。
         *
         * @param token 外部配置中的 Bearer 令牌
         * @param role 外部配置中的主体角色
         * @param organizerId 该角色绑定的主办方 ID，可为空
         * @param userId 该角色绑定的购票用户 ID，可为空
         * @throws IllegalArgumentException 令牌、角色或身份绑定非法
         */
        public Credential {
            if (token == null || token.isBlank() || role == null) {
                throw new IllegalArgumentException("开发凭据需要非空令牌及角色");
            }
            if (role == Role.ORGANIZER && (organizerId == null || organizerId <= 0)) {
                throw new IllegalArgumentException("主办方凭据需要正整数主办方编号");
            }
            if (userId != null && (role != Role.USER || userId <= 0)) {
                throw new IllegalArgumentException("购票凭据需要普通用户角色和正整数账号");
            }
            if (role == Role.USER && organizerId != null) {
                throw new IllegalArgumentException("普通用户凭据不能绑定主办方编号");
            }
        }
    }

    /**
     * 第一批发布入口识别的两类主体。
     */
    public enum Role {
        /** 可按凭据绑定的主办方编号发布场次。 */
        ORGANIZER,

        /** 完成了认证的普通用户，没有主办方发布权限。 */
        USER
    }
}
