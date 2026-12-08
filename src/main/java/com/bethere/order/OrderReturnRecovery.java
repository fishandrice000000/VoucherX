package com.bethere.order;

import java.util.UUID;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import com.bethere.common.ResultUnavailableException;
import com.bethere.reservation.RedisReservationVersionStore;
import com.bethere.session.SessionVersion;
import com.bethere.session.TicketSessionMapper;

/** 接续原桶已归还、Redis 名额尚待同步的原单。 */
@Component
final class OrderReturnRecovery {

    /** 记录原号，便于定位未确认的单笔归还。 */
    private static final Logger LOG = LoggerFactory.getLogger(OrderReturnRecovery.class);
    /** 平台订单账本。 */
    private final JdbcTemplate jdbc;
    /** 按版本和实例校验后在 Redis 补回一次名额。 */
    private final RedisReservationVersionStore redis;
    /** 持久化版本不可信时的核对意图。 */
    private final TicketSessionMapper sessions;

    /**
     * 装配主库与当前 Redis 入口。
     * @param jdbc 普通池
     * @param redis 版本核实与原号归还脚本
     * @param sessions 场次换版状态
     */
    OrderReturnRecovery(JdbcTemplate jdbc, RedisReservationVersionStore redis, TicketSessionMapper sessions) {
        this.jdbc = jdbc;
        this.redis = redis;
        this.sessions = sessions;
    }

    /** 逐批选到期原单，先延期后处理。进程中断时原号仍可重复执行。 */
    @Scheduled(fixedDelayString = "${bethere.reservation.scan-delay:1s}")
    void recover() {
        var work = jdbc.query("""
                SELECT id,session_id,return_sync_version,return_sync_server,account_id,BIN_TO_UUID(purchase_request_id)
                FROM ticket_order WHERE return_sync_due<=UNIX_TIMESTAMP(CURRENT_TIMESTAMP(6))
                ORDER BY return_sync_due,id LIMIT 32
                """, (rs, n) -> new Credit(rs.getLong(1), new SessionVersion(rs.getLong(2), rs.getLong(3)),
                rs.getString(4), rs.getLong(5), UUID.fromString(rs.getString(6))));
        for (Credit credit : work) {
            if (jdbc.update("""
                    UPDATE ticket_order SET return_sync_due=UNIX_TIMESTAMP(CURRENT_TIMESTAMP(6))+1
                    WHERE id=? AND return_sync_due<=UNIX_TIMESTAMP(CURRENT_TIMESTAMP(6))
                    """, credit.orderId()) == 0) {
                continue;
            }
            try {
                String result = redis.creditReturnedOrder(credit.version(), credit.server(), credit.accountId(),
                        credit.requestId());
                if ("WAIT".equals(result)) {
                    continue;
                }
                if ("REBUILD".equals(result)) {
                    // 仅能暂停这笔归还绑定的版本；若版本已经向前，其新快照自然包含已归还的原桶。
                    sessions.requestPause(credit.version());
                }
                jdbc.update("UPDATE ticket_order SET return_sync_due=NULL WHERE id=?", credit.orderId());
            } catch (ResultUnavailableException unavailable) {
                LOG.atWarn().addKeyValue("purchase_request_id", credit.requestId()).setCause(unavailable)
                        .log("票额已回原桶，等待同步入口名额");
            }
        }
    }

    /**
     * 主库已归还一次的原单及其归还时的开放版本。
     * @param orderId 原订单号
     * @param version 接收本次归还的入口版本
     * @param server 该版本授权的 Redis 实例
     * @param accountId 原购票账号
     * @param requestId 仅可清除此建单原号对应的账号标记
     */
    private record Credit(long orderId, SessionVersion version, String server, long accountId, UUID requestId) {
    }
}
