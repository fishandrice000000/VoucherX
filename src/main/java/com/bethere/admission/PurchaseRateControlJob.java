package com.bethere.admission;

import java.util.Optional;

/**
 * 单进程串行采样、调速与发布入口快照的任务。拒绝量只纳入过载拒绝，数据库读取失败时保留上次有效期。
 */
public interface PurchaseRateControlJob {

    /**
     * 用同一主库视图采集累计受理与完成量，经比较得出本窗口变化。调速回复未知先核实原轮次，入口保护以最近完整样本为准。
     */
    void sampleAndAdjust();

    /**
     * 读取已经整体发布的不可变快照，入口无须等待下一次数据库采样。
     *
     * @return 最近完整样本，进程尚未取得首份样本时为空
     */
    Optional<AdmissionSnapshot> latestSnapshot();
}
