package com.bethere.session;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/**
 * 发布时适用的库存桶配置。已发布场次继续使用原场次固化的实际桶数。
 * @param defaultBucketCount 请求省略桶数时的默认值
 * @param maxBucketCount 可为一个新场次配置的最大桶数
 */
@ConfigurationProperties("bethere.inventory")
public record PublicationInventorySettings(@DefaultValue("128") int defaultBucketCount,
        @DefaultValue("256") int maxBucketCount) {
    /**
     * 校验新场次的默认值和上限。
     * @param defaultBucketCount 启动配置中的默认桶数
     * @param maxBucketCount 启动配置中的桶数上限
     * @throws IllegalArgumentException 桶数非正或默认值高于上限
     */
    public PublicationInventorySettings {
        if (defaultBucketCount < 1 || maxBucketCount < 1 || defaultBucketCount > maxBucketCount) {
            throw new IllegalArgumentException(
                    "bethere.inventory.default-bucket-count 和 bethere.inventory.max-bucket-count 须为正，默认桶数不得超过上限");
        }
    }

    /**
     * 在总票额与配置默认值之间取较小值，显式桶数交给业务服务校验。
     * @param quantity 场次总票额
     * @param requested 请求中的显式桶数，省略时为空
     * @return 实际写入场次配置的桶数，总票额无效时取零交由业务拒绝
     */
    int resolve(long quantity, Integer requested) {
        return requested == null ? (int) Math.min(defaultBucketCount, Math.max(0, quantity)) : requested;
    }
}
