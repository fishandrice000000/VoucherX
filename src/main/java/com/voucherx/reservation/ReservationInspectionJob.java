package com.voucherx.reservation;

import java.time.Instant;

/**
 * 巡检仍有占用的所有活动版本，按主库事实决定延期、受理前关闭或原版本结清，领取截止后继续发现未结条目。
 */
public interface ReservationInspectionJob {

    /**
     * 分批读取到期条目并核对申请归属。查无时尝试按原版关闭，不能确认主库时保留原占用。已封住的旧版无法新建关闭记录。
     *
     * @param now 本轮巡检到期截止时刻
     * @param limit 本轮最多检查的原占用数，须为正数
     */
    void inspectDue(Instant now, int limit);
}
