package com.bethere.checkin;

import com.bethere.common.ResultUnavailableException;
import java.util.Optional;

/**
 * 主办方提交验票和按原号查回的业务入口，两种操作均使用验票专用池连接同一主库。
 */
public interface CheckInService {

    /**
     * 先查主办方与原号，再核对票的发布场次的主办方、已用事实和入场窗口。插入成功记录并确认提交后才可入场。并发唯一键冲突须结束原事务再按相同顺序查回。
     *
     * @param command 已认证主办方、票、主办方原号及本次到达时刻
     * @return 本笔已提交的回执，或本次业务拒绝、依赖不可用及提交待确认
     * @throws IllegalStateException 已确认本次未提交且发生内部错误
     */
    CheckInResult checkIn(CheckInCommand command);

    /**
     * 在主库只读该主办方的成功记录，跨入场截止仍返回原时间。暂未查到时，先前一次提交可能仍在进行。
     *
     * @param organizerId 认证主办方编号
     * @param requestNo 该主办方的原验票号
     * @return 原成功凭据，查询完成且未命中时为空
     * @throws ResultUnavailableException 专用池或主库无法完成查询
     * @throws IllegalStateException 查询发生内部错误
     */
    Optional<CheckInReceipt> findForOrganizer(long organizerId, String requestNo) throws ResultUnavailableException;
}
