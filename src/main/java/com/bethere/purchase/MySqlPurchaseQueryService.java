package com.bethere.purchase;

import java.util.Optional;
import java.util.UUID;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;

import com.bethere.common.ResultUnavailableException;
import com.bethere.order.TicketOrder;
import com.bethere.order.TicketOrderMapper;

/**
 * 从普通池的同一个主库快照读取申请与原订单，先核对归属，再生成调用方可见的原号详情。
 */
@Service
final class MySqlPurchaseQueryService implements PurchaseQueryService {

    /** 记录无法从主库确认结果的申请号和实际原因。 */
    private static final Logger LOGGER = LoggerFactory.getLogger(MySqlPurchaseQueryService.class);

    /** 按全局申请号点查主库。 */
    private final PurchaseRequestMapper requests;

    /** 在同一快照中读取成功申请的来源订单。 */
    private final TicketOrderMapper tickets;

    /** 与调用方隔离的短只读事务。 */
    private final TransactionTemplate reads;

    /**
     * 将两次读取绑定到普通池的同一主库快照。
     *
     * @param requests 申请表 Mapper
     * @param tickets 购票订单 Mapper
     * @param manager 管理普通池的事务管理器
     */
    MySqlPurchaseQueryService(PurchaseRequestMapper requests, TicketOrderMapper tickets,
            PlatformTransactionManager manager) {
        this.requests = requests;
        this.tickets = tickets;
        this.reads = new TransactionTemplate(manager);
        this.reads.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
        this.reads.setIsolationLevel(TransactionDefinition.ISOLATION_REPEATABLE_READ);
        this.reads.setReadOnly(true);
    }

    /**
     * 按本人账号查原申请。其他账号的同号记录也返回空。
     *
     * @param userId 认证用户编号
     * @param requestId 客户端原申请号
     * @return 本人已有的申请详情，查无本人记录时为空
     * @throws ResultUnavailableException 主库读取失败或成功申请缺少归属匹配的原单
     */
    @Override
    public Optional<PurchaseDetails> findForUser(long userId, UUID requestId) throws ResultUnavailableException {
        return Optional.ofNullable(lookup(userId, null, requestId).purchase());
    }

    /**
     * 复查提交用的全局申请号，命中时同时核对用户和场次。
     *
     * @param userId 认证用户编号
     * @param sessionId 本次提交的场次
     * @param requestId 客户端原申请号
     * @return 归属匹配的原申请，主库查无该号时为空
     * @throws PurchaseRequestConflictException 同号属于其他用户或场次
     * @throws ResultUnavailableException 主库读取失败或成功申请缺少归属匹配的原单
     */
    @Override
    public Optional<PurchaseDetails> findForSubmission(long userId, long sessionId, UUID requestId)
            throws PurchaseRequestConflictException, ResultUnavailableException {
        Lookup lookup = lookup(userId, sessionId, requestId);
        if (lookup.conflict()) {
            throw new PurchaseRequestConflictException();
        }
        return Optional.ofNullable(lookup.purchase());
    }

    /**
     * 在新只读事务中读取一笔申请。归属匹配时，按状态补齐原单或失败原因。
     *
     * @param userId 查询对应的可信账号
     * @param sessionId 需要同时核对的场次，仅用户查询时为空
     * @param requestId 原申请号
     * @return 查询完成后可用于答复的结果
     * @throws ResultUnavailableException 未取得可信主库详情
     */
    private Lookup lookup(long userId, Long sessionId, UUID requestId) throws ResultUnavailableException {
        try {
            return reads.execute(status -> {
                PurchaseRequest purchase = requests.findById(requestId).orElse(null);
                if (purchase == null) {
                    return new Lookup(null, false);
                }
                var reservation = purchase.reservation();
                if (reservation.userId() != userId || (sessionId != null && reservation.sessionId() != sessionId)) {
                    return new Lookup(null, true);
                }
                TicketOrder ticket = null;
                if (purchase.status() == PurchaseStatus.SUCCEEDED) {
                    ticket = tickets.findByPurchaseRequest(requestId).filter(value -> value.matchesSource(reservation))
                            .orElseThrow(() -> new IllegalStateException("成功申请缺少归属一致的来源订单"));
                }
                return new Lookup(new PurchaseDetails(requestId, reservation.sessionId(), purchase.status(), ticket,
                        purchase.failureReason(), purchase.failureReason() == PurchaseFailureReason.ALREADY_ORDERED
                                ? requests.winningRequest(requestId)
                                : null),
                        false);
            });
        } catch (RuntimeException failure) {
            LOGGER.atWarn().addKeyValue("purchase_request_id", requestId).setCause(failure)
                    .log("无法从主库核实申请详情");
            throw new ResultUnavailableException(failure);
        }
    }

    /**
     * 保存一次已完成的原号查回，归属冲突时只保留冲突标记。
     *
     * @param purchase 归属相符的详情，查无或归属冲突时为空
     * @param conflict 是否查到同号的另一归属
     */
    private record Lookup(PurchaseDetails purchase, boolean conflict) {
    }
}
