package com.bethere.admission;

import java.util.List;

import org.springframework.stereotype.Component;

/** 根据 Redis 未结清预占和进程内计数计算绝对目标速率。 */
@Component
final class BacklogAimdRatePolicy implements AimdRatePolicy {

    /** 连续窗口、积压和速率配置。 */
    private final PurchaseAdmissionProperties properties;

    /**
     * 保存本进程的调速配置。
     * @param properties 已校验的积压和速率配置
     */
    BacklogAimdRatePolicy(PurchaseAdmissionProperties properties) {
        this.properties = properties;
    }

    /**
     * 达到保护线立即暂停。暂停解除要求完整窗口逐窗低积压且发送确认量不超过首次裁决量。
     * 乘性降速使用上次触发后重新累计的增长窗口。正常放行时加性升速要求各窗低积压，
     * 且合计净流入不为正并出现过载拒绝。
     * @param currentRate Redis 当前生效速率
     * @param paused 上一份样本的暂停状态
     * @param consecutiveWindows 从旧到新排列的完整窗口
     * @param growthWindowCount 最近连续窗口中可用于降速的窗口数
     * @return 本窗口的目标速率和暂停状态
     */
    @Override
    public Decision decide(long currentRate, boolean paused, List<Window> consecutiveWindows, int growthWindowCount) {
        long rate = Math.clamp(currentRate, properties.minimumRate(), properties.maximumRate());
        if (consecutiveWindows.isEmpty()) {
            return new Decision(rate, paused);
        }
        Window newest = consecutiveWindows.getLast();
        if (newest.pending() >= properties.protectionLimit()) {
            return new Decision(rate, true);
        }
        var recent = tail(consecutiveWindows, properties.resumeSamples());
        boolean lowBacklog = recent.size() == properties.resumeSamples()
                && recent.stream().allMatch(window -> window.pending() <= properties.resumeLimit());
        if (paused) {
            boolean recovered = lowBacklog && recent.stream()
                    .allMatch(window -> window.accepted() <= window.completed());
            return recovered ? new Decision(properties.resumeRate(), false) : new Decision(rate, true);
        }
        if (newest.pending() > properties.warningLimit() && growthWindowCount >= properties.growthSamples()
                && tail(consecutiveWindows, properties.growthSamples()).stream()
                        .allMatch(window -> window.accepted() > window.completed())) {
            long reduced = Math.max(properties.minimumRate(), (long) (rate * properties.decreaseFactor()));
            return new Decision(reduced, false, reduced < rate);
        }
        if (lowBacklog && recent.stream().anyMatch(window -> window.overloadRejections() > 0)
                && recent.stream().mapToLong(window -> window.accepted() - window.completed()).sum() <= 0) {
            return new Decision(Math.min(properties.maximumRate(), rate + properties.increaseStep()), false);
        }
        return new Decision(rate, false);
    }

    /**
     * 取窗口序列的末尾，供连续条件判断。
     * @param windows 已收集的完整窗口
     * @param count 最多需要的窗口数
     * @return 按原有顺序排列的最近窗口
     */
    private List<Window> tail(List<Window> windows, int count) {
        return windows.subList(Math.max(0, windows.size() - count), windows.size());
    }
}
