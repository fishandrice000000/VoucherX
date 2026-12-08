package com.bethere.checkin;

import com.bethere.session.TimeWindow;
import java.time.Instant;
import java.util.Optional;
import org.apache.ibatis.annotations.Param;

/**
 * 全部操作均在验票专用池执行。用专用池的联查取得主办方和入场窗口，同一笔验票无需借用普通池。
 */
public interface CheckInMapper {

    /**
     * 按主办方和请求号查回成功记录，用于提交第一步、唯一键冲突复查及原号查询。
     *
     * @param organizerId 认证主办方
     * @param requestNo 该主办方的原验票号
     * @return 该主办方自己的成功记录，暂未查到时为空
     */
    Optional<TicketCheckIn> findByRequest(@Param("organizerId") long organizerId,
            @Param("requestNo") String requestNo);

    /**
     * 联查电子票和场次，取验票所需的发布场次的主办方与入场窗口。
     *
     * @param ticketId 验票终端准备验票的票号
     * @return 票的验票条件，票不存在时为空
     */
    Optional<TicketTerms> findTicketTerms(@Param("ticketId") long ticketId);

    /**
     * 按票号查是否已由某笔请求验票。向其他验票请求回复已验票时隐藏胜者的请求号。
     *
     * @param ticketId 已核对发布场次的主办方归属的票
     * @return 已提交的成功记录，查无时为空
     */
    Optional<TicketCheckIn> findByTicket(@Param("ticketId") long ticketId);

    /**
     * 插入唯一成功事实，票号主键及主办方与请求号唯一键共同仲裁并发。在提交确认前验票终端不能确认入场。
     *
     * @param checkin 主办方、票、原号及本次入口到达时间
     */
    void insert(TicketCheckIn checkin);

    /**
     * 在插入回执的同一事务内，把票的原订单从已出票转为已入场。
     * @param ticketId 本次即将提交验票回执的票号
     * @return 成功转换的原订单数，必须为一
     */
    int markCheckedIn(@Param("ticketId") long ticketId);

    /**
     * 专用池联查得到的一张票的入场条件。
     *
     * @param organizerId 原场次的主办方编号
     * @param admissionWindow 原场次发布后固定的入场窗口
     * @param issuedAt 平台生成该张电子票的时刻
     */
    public record TicketTerms(long organizerId, TimeWindow admissionWindow, Instant issuedAt) {
    }
}
