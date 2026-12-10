package com.bethere.order;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

/** 在关单或停止出票的原事务内释放原桶，并持久通知入口按同场次主库余额重建。 */
@Service
public class OrderInventoryReturn {
    /** 与关单或出票调用方共享同一事务连接。 */
    private final JdbcTemplate jdbc;

    /**
     * 装配平台主库。
     * @param jdbc 绑定调用方事务的 SQL 入口
     */
    public OrderInventoryReturn(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    /**
     * 锁住原单，核对预期状态后返还原桶一次。调用方已核实未收款或确认停止出票，并负责同事务登记退款。
     * 场次的暂停意图与归还同时提交。封旧并排清后，下一版本的准备余额包含这次归还。
     * @param orderId 原订单号
     * @param expectedStatus 调用方已核实的订单阶段
     * @param finalStatus 未付款关闭 CLOSED 或终止出票 REFUND_PENDING
     * @return 本次实际归还为真，原单不存在、已归还或状态已变为假
     * @throws IllegalArgumentException 原状态和释放目标不构成合法转换
     * @throws IllegalStateException 已锁定订单的来源桶无法归还
     */
    @Transactional(propagation = Propagation.MANDATORY)
    public boolean release(long orderId, String expectedStatus, String finalStatus) {
        boolean close = "CLOSED".equals(finalStatus) && ("AWAITING_PAYMENT".equals(expectedStatus)
                || "CLOSE_VERIFYING".equals(expectedStatus) || "PAYMENT_VERIFYING".equals(expectedStatus));
        boolean refund = "REFUND_PENDING".equals(finalStatus) && "PAID_PENDING_ISSUE".equals(expectedStatus);
        if (!close && !refund) {
            throw new IllegalArgumentException("原订单状态不允许此次票额归还");
        }
        int released = jdbc.update(
                """
                        UPDATE ticket_order SET status = ?,
                            returned_at = TIMESTAMPDIFF(MICROSECOND, '1970-01-01', UTC_TIMESTAMP(6)) * 0.000001
                        WHERE id = ? AND status = ? AND source_bucket_no IS NOT NULL AND returned_at IS NULL AND ticket_id IS NULL
                        """,
                finalStatus, orderId, expectedStatus);
        if (released == 0) {
            return false;
        }
        int credited = jdbc.update(
                """
                        UPDATE inventory_bucket b JOIN ticket_order o ON o.session_id=b.session_id AND o.source_bucket_no=b.bucket_no
                        SET b.remaining_quantity=b.remaining_quantity+1 WHERE o.id=?
                        """,
                orderId);
        if (credited != 1) {
            throw new IllegalStateException("来源桶不存在，整笔归还须回滚");
        }
        // 持场次锁确认快照与归还的先后。开放版本已有完整准备基线，按原号补一次增量。
        // 准备中的版本可能刚读过旧余额，此时登记暂停使整个不确定快照退役。
        var version = jdbc.queryForObject("""
                SELECT s.entry_state,s.reservation_version,s.redis_server_id,s.pause_requested FROM ticket_session s
                JOIN ticket_order o ON o.session_id=s.id WHERE o.id=? FOR UPDATE
                """, (rs, n) -> new ReturnVersion(rs.getString(1), rs.getLong(2), rs.getString(3), rs.getBoolean(4)),
                orderId);
        if ("OPEN".equals(version.state()) && !version.paused() && version.server() != null) {
            jdbc.update(
                    """
                            UPDATE ticket_order SET return_sync_version=?,return_sync_server=?,return_sync_due=UNIX_TIMESTAMP(CURRENT_TIMESTAMP(6))
                            WHERE id=?
                            """,
                    version.version(), version.server(), orderId);
        } else if ("REBUILDING".equals(version.state()) && !version.paused()) {
            jdbc.update("""
                    UPDATE ticket_session s JOIN ticket_order o ON o.session_id=s.id
                    SET s.pause_requested=TRUE, s.pause_target_server=s.redis_server_id WHERE o.id=?
                    """, orderId);
        }
        return true;
    }

    /**
     * 持场次锁时读到的入口版本。
     * @param state 主库入口阶段
     * @param version 当前版本
     * @param server 绑定的 Redis 实例
     * @param paused 是否已有持久暂停意图
     */
    private record ReturnVersion(String state, long version, String server, boolean paused) {
    }
}
