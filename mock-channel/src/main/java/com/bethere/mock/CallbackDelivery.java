package com.bethere.mock;

import java.io.IOException;
import java.net.http.*;
import java.time.Duration;
import java.util.concurrent.*;
import jakarta.annotation.PreDestroy;
import org.slf4j.*;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/** 渠道从已提交的通知行领取有限发送次数，HTTP 完成后持久化收悉或下次时间。 */
@Component
public class CallbackDelivery {
    /** 记录每次发送类别、原号与实际结果。 */
    private static final Logger LOG = LoggerFactory.getLogger(CallbackDelivery.class);
    /** 渠道通知表。 */
    private final JdbcClient db;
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
     * @param settings 平台地址及回调预算
     */
    public CallbackDelivery(JdbcClient db, ChannelSettings settings) {
        this.db = db;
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

    /** 每轮最多选取 128 条到期通知，领取时先计入尝试次数，发送前崩溃也受总次数约束。 */
    @Scheduled(fixedDelay = 100)
    public void scan() {
        var cb = settings.callback();
        for (Due due : db
                .sql("""
                        SELECT notice_id,payment_id,CONVERT(attempt_id USING utf8mb4) AS attempt_id,CAST(payload AS CHAR) AS payload,sent_count FROM channel_notification
                         WHERE acknowledged=FALSE AND sent_count<? AND next_send_at<=UTC_TIMESTAMP(6)
                         ORDER BY next_send_at LIMIT 128
                        """)
                .param(cb.maxAttempts()).query(Due.class).list()) {
            if (!slots.tryAcquire()) {
                return;
            }
            try {
                boolean last = due.sentCount() + 1 == cb.maxAttempts();
                Duration wait = last ? cb.callTimeout() : cb.callTimeout().plus(cb.retryDelays().get(due.sentCount()));
                int n = db.sql("""
                        UPDATE channel_notification SET sent_count=sent_count+1,
                        next_send_at=IF(?,NULL,TIMESTAMPADD(MICROSECOND,?,UTC_TIMESTAMP(6)))
                        WHERE notice_id=? AND sent_count=? AND acknowledged=FALSE AND next_send_at<=UTC_TIMESTAMP(6)
                        """).params(last, wait.toNanos() / 1000, due.noticeId(), due.sentCount()).update();
                if (n == 1) {
                    executor.execute(() -> {
                        try {
                            deliver(due);
                        } finally {
                            slots.release();
                        }
                    });
                } else {
                    slots.release();
                }
            } catch (RuntimeException ex) {
                slots.release();
                throw ex;
            }
        }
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
                int status = client.send(http, HttpResponse.BodyHandlers.discarding()).statusCode();
                ok = status >= 200 && status < 300;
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
