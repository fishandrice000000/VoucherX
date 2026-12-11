package com.bethere.admission;

import java.util.List;

/**
 * 根据连续完整窗口和配置的保护上限、恢复线、增量及降速系数计算下一步入口速率。采样中断后重新积累连续窗口，数值参数由实验确定。
 */
public interface AimdRatePolicy {

    /**
     * 积压达上限暂停，高且在连续新窗口中增长时乘性降速，低且稳定并出现过载拒绝时加性升速。
     * 满足恢复条件后从保守速率重开。一次观察最多调整一次。
     *
     * @param currentRate Redis 已确认生效的每秒令牌补充数
     * @param paused 上一轮的入口暂停状态
     * @param consecutiveWindows 从旧到新排列的连续完整窗口，首次样本只建立基线
     * @param growthWindowCount 连续完整窗口中可用于降速的末尾窗口数，上次乘性降速的触发采样是新窗口的起点
     * @return 下一轮应采用的速率及新预占暂停状态
     */
    Decision decide(long currentRate, boolean paused, List<Window> consecutiveWindows, int growthWindowCount);

    /**
     * 同一完整观察窗口的主库与入口计数。
     *
     * @param pending 窗口结束时已受理仍待处理的申请数
     * @param accepted 本窗口内首次受理数，排除关闭与重放
     * @param completed 本窗口内从待处理转成锁票终态的申请数
     * @param overloadRejections 因令牌或积压保护拒绝的新购票数，排除熔断和零名额
     */
    public record Window(long pending, long accepted, long completed, long overloadRejections) {
    }

    /**
     * 调速任务待应用的一轮决定。
     *
     * @param tokensPerSecond 目标每秒令牌补充数，受配置上下限约束
     * @param paused 积压保护是否暂停新预占
     * @param multiplicativeDecrease 目标来自净增长触发的乘性降速且实际低于限幅后的原速率
     */
    public record Decision(long tokensPerSecond, boolean paused, boolean multiplicativeDecrease) {

        /**
         * 创建保持、加速、暂停或恢复决定。
         * @param tokensPerSecond 目标每秒令牌补充数
         * @param paused 积压保护是否暂停新预占
         */
        public Decision(long tokensPerSecond, boolean paused) {
            this(tokensPerSecond, paused, false);
        }
    }
}
