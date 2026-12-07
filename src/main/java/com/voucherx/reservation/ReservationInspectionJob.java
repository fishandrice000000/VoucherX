package com.voucherx.reservation;

import java.time.Instant;

/**
 * 巡检仍有占用的所有活动版本，按主库事实决定按原号补受理、延期或原版本结清，领取截止后继续发现未结条目。
 */
public interface ReservationInspectionJob {

    /**
     * 分批取得同次 Lua 核实的到期占用和实例基线，再核对主库原号。主库查无时凭原始到达时间、原版和可信实例补受理，结果未知时保留原占用。
     *
     * @param now 本轮巡检到期截止时刻
     * @param limit 本轮最多检查的原占用数，须为正数
     */
    void inspectDue(Instant now, int limit);
}
