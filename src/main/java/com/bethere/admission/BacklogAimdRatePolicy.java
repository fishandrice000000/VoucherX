package com.bethere.admission;

import java.util.List;

import org.springframework.stereotype.Component;

/** 根据主库积压趋势和本地过载量计算绝对目标速率。 */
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
     * 应用硬保护、滞回、乘性下降和加性增长规则。只有降速需要重新收集上次触发点之后的完整窗口。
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
        var stable = tail(consecutiveWindows, properties.resumeSamples());
        boolean recovered = stable.size() == properties.resumeSamples() && stable.stream()
                .allMatch(window -> window.pending() <= properties.resumeLimit()
                        && window.accepted() <= window.completed());
        if (paused) {
            return recovered ? new Decision(properties.resumeRate(), false) : new Decision(rate, true);
        }
        if (newest.pending() > properties.warningLimit() && growthWindowCount >= properties.growthSamples()
                && tail(consecutiveWindows, properties.growthSamples()).stream()
                        .allMatch(window -> window.accepted() > window.completed())) {
            long reduced = Math.max(properties.minimumRate(), (long) (rate * properties.decreaseFactor()));
            return new Decision(reduced, false, reduced < rate);
        }
        if (recovered && stable.stream().anyMatch(window -> window.overloadRejections() > 0)) {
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
