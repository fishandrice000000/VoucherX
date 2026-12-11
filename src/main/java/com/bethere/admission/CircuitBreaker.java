package com.bethere.admission;

import java.util.Optional;

/**
 * 在同一应用实例内，按依赖共享滚动采样、冷却和试探额度。Redis、RocketMQ 和付款渠道各持自己的许可状态。
 */
public interface CircuitBreaker {

    /**
     * 原子申请一次真实业务调用许可。正常时放行，达到最低样本和故障比例时暂停，冷却后只放行本轮允许的并发试探。
     *
     * @return 绑定本实例及当前轮次的许可，本地拒绝时为空且不增加依赖调用样本
     */
    Optional<Permit> tryAcquire();

    /**
     * 区分能证明写入链路恢复的操作和辅助读取。两类操作共享在途试探额度。
     * @param recoveryEvidence 本次操作能否证明受保护的写入恢复
     * @return 允许实际调用时的一次性许可
     */
    default Optional<Permit> tryAcquire(boolean recoveryEvidence) {
        return tryAcquire();
    }

    /**
     * 预检本机是否仍须快速拒绝，不消耗许可，也不阻止冷却结束后正常试探。
     * @return 冷却未届满或半开额度耗尽时为真
     */
    default boolean rejecting() {
        return false;
    }

    /**
     * 读取该实例当前阶段，供有界维度的指标采集使用。
     *
     * @return 这个实例的当前阶段
     */
    State state();

    /**
     * 同一依赖的熔断阶段。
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
         * 读取取得许可时的阶段。依赖回复可能晚于熔断状态转换，指标按取得许可的阶段归类。
         *
         * @return 放行时的正常或半开阶段
         */
        State phaseAtAcquisition();

        /**
         * 首次报告真实调用结果后结束许可。Redis 的明确业务拒绝算正常回复，MQ 发送以 Broker 确认为成功，连接失败及确认超时计故障。
         *
         * @param dependencyResponded 本次调用是否取得对应依赖的正常回复
         */
        void complete(boolean dependencyResponded);

        /**
         * 检查取许可后是否另有调用开启了新一轮熔断。
         * @return 本次尚未开始的实际调用应延期时为真
         */
        default boolean revoked() {
            return false;
        }

        /**
         * 归还尚未实际调用的许可，释放本轮未用试探名额且不采样。已报告结果后再次关闭没有副作用。
         */
        @Override
        void close();
    }
}
