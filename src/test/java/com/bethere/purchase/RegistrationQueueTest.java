package com.bethere.purchase;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import org.junit.jupiter.api.Test;
import com.bethere.purchase.PurchaseRegistrationService.Problem;
import com.bethere.purchase.RegistrationQueue.Item;
import com.bethere.reservation.PurchaseReservation;

/** 用可控的写入回执验证有界等待、自然合批和逐号完成。 */
class RegistrationQueueTest {
    /**
     * 空闲时不等第二笔，第一批未确认期间积累的三笔按两笔和一笔写完。
     * @throws Exception 首批未能按时进入或确认写入
     */
    @Test
    void writesImmediatelyThenDrainsInOrderAndCloses() throws Exception {
        var started = new CompletableFuture<Void>();
        var commit = new CompletableFuture<Void>();
        var sizes = new CopyOnWriteArrayList<List<Long>>();
        var settings = new RegistrationSettings(RegistrationSettings.Mode.ADAPTIVE, 1, 2, 3);
        var queue = new RegistrationQueue(settings, items -> {
            sizes.add(items.stream().map(i -> i.command().userId()).toList());
            started.complete(null);
            commit.orTimeout(5, TimeUnit.SECONDS).join();
            return items.stream().<PurchaseRegistrationService.Acceptance>map(
                    i -> i.command().userId() == 2 ? Problem.ENTRY_CHANGED : Problem.REQUEST_CONFLICT).toList();
        });
        try (queue) {
            var first = queue.submit(item(1));
            started.get(3, TimeUnit.SECONDS);
            var second = queue.submit(item(2));
            var third = queue.submit(item(3));
            var last = queue.submit(item(4));
            assertThat(first).isNotDone();
            assertThat(queue.submit(item(5))).isCompletedWithValue(Problem.UNAVAILABLE);
            commit.complete(null);
            assertThat(first.get(3, TimeUnit.SECONDS)).isEqualTo(Problem.REQUEST_CONFLICT);
            assertThat(second.get(3, TimeUnit.SECONDS)).isEqualTo(Problem.ENTRY_CHANGED);
            assertThat(third.get(3, TimeUnit.SECONDS)).isEqualTo(Problem.REQUEST_CONFLICT);
            assertThat(last.get(3, TimeUnit.SECONDS)).isEqualTo(Problem.REQUEST_CONFLICT);
        }
        assertThat(queue.submit(item(6))).isCompletedWithValue(Problem.UNAVAILABLE);
        assertThat(sizes).containsExactly(List.of(1L), List.of(2L, 3L), List.of(4L));
    }

    /** 单批异常正常传回，关闭时要等随后接收的工作完成。 */
    @Test
    void survivesFailedTransactionAndFinishesAcceptedWork() {
        var fail = new AtomicBoolean(true);
        var settings = new RegistrationSettings(RegistrationSettings.Mode.ADAPTIVE, 1, 2, 3);
        var queue = new RegistrationQueue(settings, items -> {
            if (fail.getAndSet(false)) {
                throw new IllegalStateException("故障注入");
            }
            return List.of(Problem.OUTCOME_UNKNOWN);
        });
        CompletableFuture<PurchaseRegistrationService.Acceptance> second;
        try (queue) {
            assertThatThrownBy(() -> queue.submit(item(1)).orTimeout(3, TimeUnit.SECONDS).join())
                    .hasRootCauseMessage("故障注入");
            second = queue.submit(item(2));
        }
        assertThat(second).isCompletedWithValue(Problem.OUTCOME_UNKNOWN);
    }

    /** 批次和排队上限非法时拒绝启动，避免永远无法领取工作。 */
    @Test
    void rejectsInvalidBudgets() {
        var adaptive = RegistrationSettings.Mode.ADAPTIVE;
        assertThatThrownBy(() -> new RegistrationSettings(adaptive, 0, 1, 1))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new RegistrationSettings(adaptive, 1, 0, 1))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new RegistrationSettings(adaptive, 1, 1, -1))
                .isInstanceOf(IllegalArgumentException.class);
    }

    /**
     * 构造可按用户区分的原号。
     * @param user 本次请求的用户
     * @return 与预占一致的入队凭据
     */
    private Item item(long user) {
        var id = UUID.randomUUID();
        return new Item(new SubmitPurchaseCommand(user, 1, id, Instant.now(), false),
                new PurchaseReservation(1, 1, user, id), "redis", System.nanoTime());
    }
}
