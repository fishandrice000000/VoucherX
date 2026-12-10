package com.bethere.mock;

import java.io.IOException;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import tools.jackson.databind.ObjectMapper;

/** 从账本的到期队列领取通知，在锁外发送 HTTP 并记录每次实际结果。 */
@Component
public class CallbackDelivery {
    /** 通知发送的原号、次数和实际结果。 */
    private static final Logger LOG = LoggerFactory.getLogger(CallbackDelivery.class);
    /** 同进程的资金及通知事实。 */
    private final ChannelLedger ledger;
    /** 通知 HTTP 的真实发送配置。 */
    private final ChannelSettings settings;
    /** HTTP 正文编码。 */
    private final ObjectMapper json;
    /** 带建连时限的 HTTP 客户端。 */
    private final HttpClient client;
    /** 每条网络请求使用独立虚拟线程。 */
    private final ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor();
    /** 同一时刻最多在途的通知数。 */
    static final int LIMIT = 256;
    /** 领取前保留并发槽，结果写入后归还。 */
    private final Semaphore slots = new Semaphore(LIMIT);
    /** 单线程等待到期队列及并发槽。 */
    private final Thread dispatcher = Thread.ofVirtual().name("mock-callback-dispatch").unstarted(this::dispatch);

    /** 配置进程内调度、回调地址和超时。
     * @param ledger 内存渠道账本
     * @param settings 已校验的配置
     * @param json HTTP JSON 编码器
     */
    public CallbackDelivery(ChannelLedger ledger, ChannelSettings settings, ObjectMapper json) {
        this.ledger = ledger;
        this.settings = settings;
        this.json = json;
        this.client = HttpClient.newBuilder().connectTimeout(settings.callback().connectTimeout()).build();
    }

    /** 在 Spring 完成注入后启动等待到期队列的单线程。 */
    @PostConstruct
    void start() {
        dispatcher.start();
    }

    /** 逐次保留并发槽并领取一条通知，派发线程在网络完成后归还槽位。 */
    private void dispatch() {
        try {
            while (!Thread.currentThread().isInterrupted()) {
                slots.acquire();
                var claimed = ledger.claim();
                executor.execute(() -> {
                    try {
                        deliver(claimed);
                    } finally {
                        slots.release();
                    }
                });
            }
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
        }
    }

    /** 发出一次已领取通知，按实际返回值记录结果，失败则触发限次退避。
     * @param due 已领取的通知及发送编号
     */
    void deliver(ChannelLedger.Delivery due) {
        var notice = due.notice();
        var statement = notice.statement();
        String p = statement.paymentId();
        String id = notice.noticeId();
        boolean ok = false;
        try {
            if (settings.faultInjection().hits("DROP_CALLBACK", p)
                    || settings.faultInjection().hits("DROP_CALLBACK", id)) {
                ChannelFaultHit.record("callback", "DROP_CALLBACK", p, statement.attemptId(), id);
            } else {
                var http = HttpRequest.newBuilder(settings.callbackUrl()).timeout(settings.callback().callTimeout())
                        .header("Content-Type", "application/json")
                        .POST(HttpRequest.BodyPublishers.ofString(json.writeValueAsString(notice))).build();
                long start = System.nanoTime();
                try {
                    int status = client.send(http, HttpResponse.BodyHandlers.discarding()).statusCode();
                    ok = status >= 200 && status < 300;
                } finally {
                    LOG.debug("operation=callback_http notice={} startNanos={} elapsedNanos={}", id,
                            start, System.nanoTime() - start);
                }
            }
        } catch (IOException | RuntimeException ex) {
            LOG.debug("渠道回调发送失败", ex);
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
        } finally {
            ledger.complete(due, ok, settings.callback());
            LOG.info("operation=callback payment={} notice={} try={} acknowledged={}", p, id, due.sentCount(), ok);
        }
    }

    /** 停止等候和在途 HTTP。 */
    @PreDestroy
    public void shutdown() {
        dispatcher.interrupt();
        try {
            dispatcher.join();
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
        } finally {
            executor.shutdownNow();
            client.close();
        }
    }
}
