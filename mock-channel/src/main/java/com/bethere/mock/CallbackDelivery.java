package com.bethere.mock;

import java.io.IOException;
import java.net.http.*;
import java.sql.Types;
import java.util.List;
import java.util.stream.Collectors;
import java.util.concurrent.*;
import jakarta.annotation.PreDestroy;
import org.slf4j.*;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;

/** 渠道从已提交的通知行领取有限发送次数，HTTP 完成后持久化收悉或下次时间。 */
@Component
public class CallbackDelivery {
    /** 记录每次发送类别、原号与实际结果。 */
    private static final Logger LOG = LoggerFactory.getLogger(CallbackDelivery.class);
    /** 渠道通知表。 */
    private final JdbcClient db;
    /** 仅持有通知行锁到领取事务提交为止，读已提交隔离使付款可同时插入新待办。 */
    private final TransactionTemplate claimTransaction;
    /** 每批最多领取的通知数。 */
    private static final int BATCH_SIZE = 128;
    /** 生效的回调设置。 */
    private final ChannelSettings settings;
    /** 带连接超时的 HTTP 客户端。 */
    private final HttpClient client;
    /** 网络操作在调度线程外运行。 */
    private final ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor();
    /** 同一进程最多持有 256 个任务，从领取发送权保留至回调结果写回。 */
    private final Semaphore slots = new Semaphore(256);

    /** 连接渠道主库并配置 HTTP 建连时限。
     * @param db 渠道数据库客户端
     * @param transactions 渠道库事务管理器
     * @param settings 平台地址及回调预算
     */
    public CallbackDelivery(JdbcClient db, PlatformTransactionManager transactions, ChannelSettings settings) {
        this.db = db;
        this.claimTransaction = new TransactionTemplate(transactions);
        this.claimTransaction.setIsolationLevel(TransactionDefinition.ISOLATION_READ_COMMITTED);
        this.settings = settings;
        this.client = HttpClient.newBuilder().connectTimeout(settings.callback().connectTimeout()).build();
    }

    /**
     * 一条已经提交的待回调快照。
     * @param noticeId 原通知号
     * @param paymentId 支付单号
     * @param attemptId 该通知对应的付款尝试
     * @param payload 固化的 JSON
     * @param sentCount 已领取的发送次数
     */
    public record Due(String noticeId, String paymentId, String attemptId, String payload, int sentCount) {
    }

    /** 为本批预留发送槽，提交领取事务后才派发 HTTP。满批且还有容量时立即再领。 */
    @Scheduled(fixedDelay = 100)
    public void scan() {
        while (!executor.isShutdown()) {
            int limit = Math.min(BATCH_SIZE, slots.availablePermits());
            if (limit == 0 || !slots.tryAcquire(limit)) {
                return;
            }
            int reserved = limit;
            try {
                long start = System.nanoTime();
                List<Due> batch = claim(limit);
                if (!batch.isEmpty()) {
                    LOG.debug("operation=claim size={} limit={} durationMicros={}", batch.size(), limit,
                            (System.nanoTime() - start) / 1000);
                }
                for (Due due : batch) {
                    executor.execute(() -> {
                        try {
                            deliver(due);
                        } finally {
                            slots.release();
                        }
                    });
                    reserved--;
                }
                if (batch.size() < limit) {
                    return;
                }
            } finally {
                // 归还空位及未能派发的名额；已提交但未派发的通知按库内时间恢复。
                slots.release(reserved);
            }
        }
    }

    /** 锁定到期行，按已尝试次数成组更新。每组共用下次恢复时间，最后一次领取后停止自动重试。
     * @param limit 本次已预留的发送名额
     * @return 领取事务成功提交的通知及领取前的发送次数
     */
    List<Due> claim(int limit) {
        var cb = settings.callback();
        return claimTransaction.execute(tx -> {
            List<Due> batch = db.sql("""
                    SELECT notice_id,payment_id,CONVERT(attempt_id USING utf8mb4) AS attempt_id,payload,sent_count
                      FROM channel_notification FORCE INDEX (ix_callback_due)
                     WHERE acknowledged=FALSE AND next_send_at<=UTC_TIMESTAMP(6) AND sent_count<:max
                     ORDER BY next_send_at,notice_id LIMIT :batch FOR UPDATE SKIP LOCKED
                    """).param("max", cb.maxAttempts()).param("batch", limit).query(Due.class).list();
            var groups = batch.stream().collect(Collectors.groupingBy(Due::sentCount,
                    Collectors.mapping(Due::noticeId, Collectors.toList())));
            for (var group : groups.entrySet()) {
                int previous = group.getKey();
                Long waitMicros = null;
                if (previous + 1 < cb.maxAttempts()) {
                    waitMicros = cb.callTimeout().plus(cb.retryDelays().get(previous)).toNanos() / 1000;
                }
                int updated = db.sql("""
                        UPDATE channel_notification SET sent_count=sent_count+1,
                               next_send_at=TIMESTAMPADD(MICROSECOND,:wait,UTC_TIMESTAMP(6))
                         WHERE notice_id IN (:ids)
                        """).param("wait", waitMicros, Types.BIGINT).param("ids", group.getValue()).update();
                if (updated != group.getValue().size()) {
                    throw new IllegalStateException("渠道回调领取行数与已锁定通知数不同");
                }
            }
            return batch;
        });
    }

    /** 发出单次通知，失败时从本次实际结束计时。
     * @param due 已原子领取本次发送权的记录
     */
    void deliver(Due due) {
        boolean ok = false;
        try {
            if (settings.faultInjection().hits("DROP_CALLBACK", due.paymentId())
                    || settings.faultInjection().hits("DROP_CALLBACK", due.noticeId())) {
                ChannelFaultHit.record("callback", "DROP_CALLBACK", due.paymentId(), due.attemptId(), due.noticeId());
            } else {
                var http = HttpRequest.newBuilder(settings.callbackUrl()).timeout(settings.callback().callTimeout())
                        .header("Content-Type", "application/json")
                        .POST(HttpRequest.BodyPublishers.ofString(due.payload())).build();
                long start = System.nanoTime();
                try {
                    int status = client.send(http, HttpResponse.BodyHandlers.discarding()).statusCode();
                    ok = status >= 200 && status < 300;
                } finally {
                    LOG.debug("operation=callback_http notice={} startNanos={} elapsedNanos={}", due.noticeId(),
                            start, System.nanoTime() - start);
                }
            }
        } catch (IOException ex) {
            LOG.debug("渠道回调连接中断", ex);
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
        }
        LOG.info("operation=callback payment={} notice={} try={} acknowledged={}", due.paymentId(), due.noticeId(),
                due.sentCount() + 1, ok);
        if (ok) {
            db.sql("UPDATE channel_notification SET acknowledged=TRUE,next_send_at=NULL WHERE notice_id=?")
                    .param(due.noticeId()).update();
        } else if (due.sentCount() + 1 < settings.callback().maxAttempts()) {
            long micros = settings.callback().retryDelays().get(due.sentCount()).toNanos() / 1000;
            db.sql("""
                    UPDATE channel_notification SET next_send_at=TIMESTAMPADD(MICROSECOND,?,UTC_TIMESTAMP(6))
                    WHERE notice_id=? AND sent_count=? AND acknowledged=FALSE
                    """).params(micros, due.noticeId(), due.sentCount() + 1).update();
        }
    }

    /** 停止本进程正在运行的回调线程。 */
    @PreDestroy
    public void shutdown() {
        executor.shutdownNow();
    }
}
