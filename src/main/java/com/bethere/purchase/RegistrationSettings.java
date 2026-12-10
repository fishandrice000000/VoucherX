package com.bethere.purchase;

import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * 控制购票申请登记的事务粒度，不改变购票池上限。
 *
 * @param mode 每笔一个事务或由后台写线程合并当前积压
 * @param workers 同时执行批量登记的线程数
 * @param maxBatchSize 同一事务允许的最大申请数
 * @param queueCapacity 已预占且等待写线程的最大申请数
 */
@ConfigurationProperties("bethere.purchase.registration")
public record RegistrationSettings(Mode mode, int workers, int maxBatchSize, int queueCapacity) {
    /** 每个实例启动时固定一种写入策略。 */
    public enum Mode {
        /** 在原调用线程内单笔提交。 */
        SINGLE,
        /** 空闲即写，繁忙时合并已到达的申请。 */
        ADAPTIVE
    }

    /**
     * 绑定配置时检查模式与资源上限。
     * @param mode 登记策略
     * @param workers 写线程数
     * @param maxBatchSize 每批申请上限
     * @param queueCapacity 等待位置上限
     * @throws IllegalArgumentException 未指定模式或任一上限不是正数
     */
    public RegistrationSettings {
        if (mode == null || workers < 1 || maxBatchSize < 1 || queueCapacity < 1) {
            throw new IllegalArgumentException("请指定受理登记模式，写线程、批量和队列容量均须为正数");
        }
    }
}
