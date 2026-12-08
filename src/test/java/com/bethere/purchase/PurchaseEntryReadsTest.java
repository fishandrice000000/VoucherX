package com.bethere.purchase;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

import org.junit.jupiter.api.Test;

import com.bethere.session.TicketSessionMapper;

/** 验证 Redis 通信故障时普通查回和 GET 的独立预算。 */
final class PurchaseEntryReadsTest {

    /** 并发满时拒绝新的 POST。释放仅归还并发名额，已消耗的速率令牌仍需等待补充。 */
    @Test
    void limitsDatabaseFallbackAndReservesAnIndependentGetLane() {
        var reads = new PurchaseEntryReads(mock(TicketSessionMapper.class), 1, 2, 1, 1, 1, 1);
        try (var post = reads.acquire(false); var get = reads.acquire(true)) {
            assertThat(post).isNotNull();
            assertThat(get).isNotNull();
            assertThat(reads.acquire(false)).isNull();
            assertThat(reads.acquire(true)).isNull();
        }
        try (var next = reads.acquire(false)) {
            assertThat(next).isNotNull();
        }
        assertThat(reads.acquire(false)).isNull();
        assertThat(reads.acquire(true)).isNull();
    }
}
