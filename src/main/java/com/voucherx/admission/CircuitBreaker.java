package com.voucherx.admission;

import java.util.Optional;

/**
 * 一个进程内对一种依赖操作采样和发放许可。Redis 新预占与 RocketMQ 发券发送各持一套独立样本、冷却时间和试探名额。阈值由该操作的配置决定。
 */
public interface CircuitBreaker {

    /**
     * 原子申请一次真实业务调用许可。正常时放行，达到最低样本和故障比例时暂停，冷却后只放行本轮允许的并发试探。
     *
     * @return 绑定本实例及当前轮次的许可，本地拒绝时为空且不增加依赖调用样本
     */
    Optional<Permit> tryAcquire();

    /**
     * 读取该实例当前阶段，供有界维度的指标采集使用。
     *
     * @return 这个实例的当前阶段
     */
    State state();

    /**
     * 一种依赖操作的熔断阶段。
     */
    public enum State {
        /**
         * 正常放行并采集真实调用结果。
         */
        CLOSED,

        /**
         * 暂停该类常规调用，等待冷却。
         */
        OPEN,

        /**
         * 允许有限数量的真实调用试探。
         */
        HALF_OPEN
    }

    /**
     * 一笔调用的许可。申请方负责在所有退出路径释放它。完成和归还只能生效一次，迟到回报仍归原轮次。
     */
    public interface Permit extends AutoCloseable {

        /**
         * 读取发放本许可时的阶段。依赖回复可能晚于一次熔断状态转换，指标按发放时的阶段归类。
         *
         * @return 发放时的正常或半开阶段
         */
        State phaseAtAcquisition();

        /**
         * 首次报告真实调用结果后结束许可。Redis 的明确业务拒绝算正常回复，MQ 发送以 Broker 确认为成功，连接失败及确认超时计故障。
         *
         * @param dependencyResponded 本次调用是否取得对应依赖的正常回复
         */
        void complete(boolean dependencyResponded);

        /**
         * 归还尚未实际调用的许可，释放本轮未用试探名额且不采样。已报告结果后再次关闭没有副作用。
         */
        @Override
        void close();
    }
}
