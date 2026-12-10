package com.bethere.purchase;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;

import com.bethere.reservation.PurchaseReservation;

/**
 * 普通池访问全局申请号和补发索引。锁及唯一键冲突由事务服务处理，主库异常不能折算为查无或条件未命中。
 */
@Mapper
public interface PurchaseRequestMapper {

    /**
     * 按二进制主键顺序分页读取所有状态的原号。
     * @param after 上一页最后的 UUID 文本，首页为空
     * @param limit 每页读取的原号上限
     * @return 用于重建过滤器的规范 UUID 文本
     */
    List<String> scanFilterIds(@Param("after") String after, @Param("limit") int limit);

    /**
     * 按全局原号读取申请归属、状态和原预占版本。
     *
     * @param requestId 客户端申请号
     * @return 主库中的同号事实，读取完成且未命中时为空
     */
    Optional<PurchaseRequest> findById(@Param("requestId") UUID requestId);

    /**
     * 在单桶锁票事务中按申请号取排他锁，持有至事务结束。
     *
     * @param requestId 消费者收到的申请号
     * @return 已锁定的原记录，确无记录时为空
     */
    Optional<PurchaseRequest> lockById(@Param("requestId") UUID requestId);

    /**
     * 在受理事务中插入待处理行，固定受理时间取数据库当前时间，首次检查时间在此基础上加等待间隔。同号并发登记共用申请号唯一键。
     *
     * @param reservation 已通过场次共享锁下状态与版本校验的占用
     * @param arrivedAt 本次已满足售票窗口的入口到达时刻
     * @param firstCheckDelay 距离首次补发检查的正间隔
     */
    void insertPending(@Param("reservation") PurchaseReservation reservation, @Param("arrivedAt") Instant arrivedAt,
            @Param("firstCheckDelay") Duration firstCheckDelay);

    /**
     * 在同一个语句内写入所有已通过场次校验的申请，遇到重复主键让事务整体回滚。
     * @param items 包含原号、归属和原始到达时刻的非空批次
     * @param firstCheckDelay 相对数据库受理时刻的首次补发间隔
     */
    void insertPendingBatch(@Param("items") List<RegistrationQueue.Item> items,
            @Param("firstCheckDelay") Duration firstCheckDelay);

    /**
     * 仅将仍待处理的行置为成功并记录完成时间、清除下次补发时间，未命中时锁票服务回滚本次扣桶和建单。
     *
     * @param requestId 刚刚成功创建来源订单的申请号
     * @return 成功转换一行时为一，未匹配待处理时为零
     */
    int markSucceeded(@Param("requestId") UUID requestId);

    /**
     * 仅将仍待处理的行置为业务失败，记录原因和完成时间并清除补发时间。
     *
     * @param requestId 需要结束的待处理申请
     * @param reason 已经过主库复核的失败原因
     * @param winner 竞争失败时的胜方原号，其他失败为空
     * @return 成功转换一行时为一，未匹配待处理时为零
     */
    int markFailed(@Param("requestId") UUID requestId, @Param("reason") PurchaseFailureReason reason,
            @Param("winner") UUID winner);

    /**
     * 查回已失败申请在裁决时记录的胜方原号。
     * @param requestId 已受理的败方申请号
     * @return 当时建单的原号
     */
    UUID winningRequest(@Param("requestId") UUID requestId);

    /**
     * 按数据库当前时钟扫描到期的待处理行，按下次检查时刻、申请号升序返回。读取本身保留检查时间。
     *
     * @param limit 本轮串行处理的正整数批量上限
     * @return 本轮到期申请号
     */
    List<UUID> findDue(@Param("limit") int limit);

    /**
     * 仅对仍待处理且仍到期的申请推迟下一次检查。基准为 MySQL 当前时间，首次受理时刻保持原值。补发方须确认调用方的事务提交后才可发送。
     *
     * @param requestId 已经取得 MQ 发送许可的申请号
     * @param delay 距下次到期检查的正间隔
     * @return 成功推迟时为一，条件未命中时为零
     */
    int postponeIfDue(@Param("requestId") UUID requestId, @Param("delay") Duration delay);

    /**
     * 统计一场场次在目标版本之前所有已受理但未处理完的申请，供换版排清判断。
     *
     * @param sessionId 正在重建的场次
     * @param targetVersion 已递增并封住旧受理的版本
     * @return 该场次所有较早版本的待处理总数
     */
    long countPendingBeforeVersion(@Param("sessionId") long sessionId, @Param("targetVersion") long targetVersion);

    /**
     * 从同一主库一致性视图读累计新受理与累计完成数，调速任务取两者之差得到积压。
     *
     * @return 同一快照内的两项累计数
     */
    Totals readTotals();

    /**
     * 一次从主库按固定受理时刻查最老待处理，年龄取 MySQL 当前时间。
     * @return 最老一笔及年龄，无待处理时为空
     */
    Optional<PendingAge> findOldestPending();

    /**
     * 一笔最老待处理申请的主库证据。
     * @param requestId 供超龄告警定位的原号
     * @param ageMillis MySQL 当前时间减首次受理时刻，单位为毫秒
     */
    record PendingAge(UUID requestId, long ageMillis) {
    }

    /**
     * 全平台申请的同一快照计数。
     *
     * @param accepted 待处理、成功和失败的总数，排除受理前关闭
     * @param completed 锁票成功和业务失败的总数，重投不重复计数
     */
    public record Totals(long accepted, long completed) {
    }
}
