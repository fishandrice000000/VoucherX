package com.bethere.order.lock;

import java.util.Optional;
import java.util.UUID;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import com.bethere.purchase.PurchaseRequest;
import com.bethere.purchase.PurchaseStatus;
import com.bethere.order.TicketOrder;
import com.bethere.order.TicketOrderMapper;
import com.bethere.order.lock.OrderLockResult.Failed;
import com.bethere.order.lock.OrderLockResult.Locked;
import com.bethere.order.lock.OrderLockResult.Retry;

/**
 * 将当前事务读到的申请转换为可直接确认的锁票结果。成功申请须有归属一致的来源订单。
 */
@Component
final class OrderLockRecords {

    /** 记录异常申请号及缺少可信来源订单的情况。 */
    private static final Logger LOGGER = LoggerFactory.getLogger(OrderLockRecords.class);

    /** 从当前事务读取已成功申请的原单。 */
    private final TicketOrderMapper tickets;

    /**
     * 使用普通池的购票订单 Mapper 核对成功事实。
     *
     * @param tickets 购票订单 Mapper
     */
    OrderLockRecords(TicketOrderMapper tickets) {
        this.tickets = tickets;
    }

    /**
     * 读到待处理行时交给锁票流程，其余状态在原号上裁决。
     *
     * @param requestId 锁票调用提供的全局号
     * @param purchase 当前事务读到的申请行，查无时为空
     * @return 已有终态或不能继续处理的原因，只有待处理时返回空
     */
    Optional<OrderLockResult> readKnown(UUID requestId, PurchaseRequest purchase) {
        PurchaseStatus status = purchase == null ? PurchaseStatus.CLOSED : purchase.status();
        return switch (status) {
            case PENDING -> Optional.empty();
            case SUCCEEDED -> Optional.of(readLocked(purchase));
            case FAILED -> Optional.of(new Failed(purchase.reservation(), purchase.failureReason(), false));
            case CLOSED -> {
                LOGGER.atWarn().addKeyValue("purchase_request_id", requestId).log("锁票申请不存在或已在受理前关闭");
                yield Optional.of(Retry.INVALID_REQUEST);
            }
        };
    }

    /**
     * 按来源号和归属核实既有成功结果。
     *
     * @param purchase 已提交的成功申请
     * @return 查回的原单，或主库事实无法核实时的重试结果
     */
    private OrderLockResult readLocked(PurchaseRequest purchase) {
        var reservation = purchase.reservation();
        TicketOrder ticket = tickets.findByPurchaseRequest(reservation.requestId())
                .filter(value -> value.matchesSource(reservation)).orElse(null);
        if (ticket == null) {
            LOGGER.atError().addKeyValue("purchase_request_id", reservation.requestId())
                    .log("成功申请缺少归属一致的来源订单");
            return Retry.PRIMARY_UNAVAILABLE;
        }
        return new Locked(reservation, ticket.id(), false);
    }
}
