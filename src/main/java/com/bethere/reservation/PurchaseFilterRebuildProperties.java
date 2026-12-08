package com.bethere.reservation;

import java.time.Duration;

import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * 原号过滤器重建的请求等待、跨进程租约和分批读取配置。
 * @param waitTimeout 单次入口查询等待后台重建的总时长
 * @param retryInterval 后台未获租约或未完成一轮重建后再次认领的间隔
 * @param leaseDuration Redis 持有者首次认领及每次续约的时长，使用毫秒精度
 * @param requestPageSize MySQL 每页读取的历史申请号上限
 * @param activeScanCount 扫描 Redis 在途申请号时传给 HSCAN 的 COUNT 提示
 * @param bindingPageSize MySQL 每页读取的旧实例场次绑定上限
 */
@ConfigurationProperties("bethere.purchase.filter-rebuild")
record PurchaseFilterRebuildProperties(Duration waitTimeout, Duration retryInterval, Duration leaseDuration,
        int requestPageSize, int activeScanCount, int bindingPageSize) {

    /**
     * 在启动时检查等待、租约和批量参数。
     * @param waitTimeout 前台等待重建的时间预算
     * @param retryInterval 后台再次争用租约前等待的时间
     * @param leaseDuration 获取及延长 Redis 租约的时间
     * @param requestPageSize 每页历史申请号上限
     * @param activeScanCount Redis 在途申请号扫描提示
     * @param bindingPageSize 每页旧实例场次绑定上限
     * @throws IllegalArgumentException 等待或重试间隔非正、租约小于一毫秒或任一批量小于一
     */
    PurchaseFilterRebuildProperties {
        if (waitTimeout == null || !waitTimeout.isPositive() || retryInterval == null || !retryInterval.isPositive()) {
            throw new IllegalArgumentException("过滤器重建的等待和重试间隔必须为正");
        }
        if (leaseDuration == null || leaseDuration.toMillis() < 1) {
            throw new IllegalArgumentException("过滤器重建租约至少为一毫秒");
        }
        if (requestPageSize < 1 || activeScanCount < 1 || bindingPageSize < 1) {
            throw new IllegalArgumentException("过滤器重建的分页大小和扫描提示必须为正整数");
        }
    }
}
