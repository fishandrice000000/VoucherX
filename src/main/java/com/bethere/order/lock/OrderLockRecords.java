package com.bethere.order.lock;

import com.bethere.purchase.PurchaseHandoff.Application;

import java.util.Optional;
import java.util.UUID;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import com.bethere.purchase.PurchaseRequest;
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
     * 使用当前路由的订单 Mapper 核对成功事实。
     *
     * @param tickets 购票订单 Mapper
     */
    OrderLockRecords(TicketOrderMapper tickets) {
        this.tickets = tickets;
    }

    /**
     * 尚无裁决时交给锁票流程，其余状态在原号上裁决。
     *
     * @param application 已验签的完整消息
     * @param purchase 当前事务读到的订单裁决，查无时为空
     * @return 已有终态或不能继续处理的原因，未裁决时返回空
     */
    Optional<OrderLockResult> readKnown(Application application, PurchaseRequest purchase) {
        if (purchase == null) {
            return Optional.empty();
        }
        UUID requestId = application.hold().requestId();
        if (!purchase.reservation().equals(application.hold()) || !application.arrived().equals(purchase.arrivedAt())) {
            LOGGER.atError().addKeyValue("purchase_request_id", requestId).log("原消息与已保存裁决归属或到达时间不符");
            return Optional.of(Retry.INVALID_REQUEST);
        }
        return switch (purchase.status()) {
            case PENDING -> Optional.of(Retry.PRIMARY_UNAVAILABLE);
            case SUCCEEDED -> Optional.of(readLocked(purchase));
            case FAILED -> Optional.of(new Failed(purchase.reservation(), purchase.failureReason(), false));
            case CLOSED -> {
                LOGGER.atWarn().addKeyValue("purchase_request_id", requestId).log("历史申请已在受理前关闭");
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
