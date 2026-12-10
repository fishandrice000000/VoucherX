package com.bethere.purchase;

import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import java.time.Instant;
import java.util.Base64;
import java.util.UUID;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import com.bethere.reservation.PurchaseReservation;

/** 绑定受理承诺点，区分仅供查询的签名回执和可触发主库登记的完整消息。 */
@Component
public final class PurchaseHandoff {
    /** 完整 LOCK_ORDER 的签名属性名，原号仍是消息体和业务键。 */
    public static final String APPLICATION = "BT_APPLICATION";
    /** 本人查询可以带回的受理凭证头。 */
    public static final String RECEIPT = "X-BeThere-Receipt";
    /** 仅 Broker 模式持有的签名材料，禁止写入启动回执。 */
    private final SecretKeySpec key;

    /**
     * 读取部署选择和独立密钥。默认路径无需为消息增加签名。
     * @param mode mysql 或 broker
     * @param secret 跨重启保存的高熵密钥
     * @throws IllegalArgumentException 模式错误或持久受理缺少足够长度的密钥
     */
    public PurchaseHandoff(@Value("${bethere.purchase.handoff}") String mode,
            @Value("${bethere.purchase.receipt-secret:}") String secret) {
        if ("mysql".equals(mode)) {
            key = null;
        } else if ("broker".equals(mode) && secret.strip().getBytes(StandardCharsets.UTF_8).length >= 32) {
            key = new SecretKeySpec(secret.getBytes(StandardCharsets.UTF_8), "HmacSHA256");
        } else {
            throw new IllegalArgumentException("受理模式须为 mysql 或 broker，broker 须提供至少 32 字节独立密钥");
        }
    }

    /** @return 当前是否由单 Broker 同步刷盘后向用户承诺受理 */
    public boolean broker() {
        return key != null;
    }

    /**
     * 为本人签发仅证明曾受理的回执，场次以外的绑定信息由 GET 提供。
     * @param user 认证账号
     * @param id 原申请号
     * @param session 场次号
     * @return 版本、场次与消息认证码
     */
    public String receipt(long user, UUID id, long session) {
        return "r1." + session + "." + sign("receipt|" + id + "|" + user + "|" + session);
    }

    /**
     * 先校验凭证与当前登录账号和原号的绑定，不信任客户端单独给出的场次。
     * @param user 认证账号
     * @param id 路径原号
     * @param value 请求携带的凭证，允许缺省
     * @return 验证通过时的场次，否则为空
     */
    public Long verifiedSession(long user, UUID id, String value) {
        if (!broker() || value == null || value.length() > 80 || !value.startsWith("r1.")) {
            return null;
        }
        int end = value.indexOf('.', 3);
        if (end < 4) {
            return null;
        }
        try {
            long session = Long.parseLong(value.substring(3, end));
            return session > 0 && equal(receipt(user, id, session), value) ? session : null;
        } catch (NumberFormatException invalid) {
            return null;
        }
    }

    /**
     * 序列化完整原占用，签名涵盖消息体原号与全部登记字段。
     * @param reservation 可信原占用
     * @param arrived 首次成功预占使用的服务端到达时刻
     * @param server 实际执行预占的 Redis 进程标识
     * @return 仅含可打印字符的版本化属性
     */
    public String encode(PurchaseReservation reservation, Instant arrived, String server) {
        String data = "a1|" + reservation.requestId() + "|" + reservation.userId() + "|" + reservation.sessionId()
                + "|" + reservation.reservationVersion() + "|" + arrived + "|" + server;
        return data + "|" + sign(data);
    }

    /**
     * 在消费者取得可信参数前拒绝串号、被改写的属性和未知版本。
     * @param id 从消息体取得的全局原号
     * @param value 完整消息属性
     * @return 可复用原登记事务的申请
     * @throws IllegalArgumentException 当前模式不接收完整消息或签名、字段不合法
     */
    public Application decode(UUID id, String value) {
        if (!broker() || value == null || value.length() > 512) {
            throw new IllegalArgumentException("无法验证完整申请");
        }
        String[] p = value.split("[|]", -1);
        if (p.length != 8 || !"a1".equals(p[0]) || !id.toString().equals(p[1])
                || !equal(sign(value.substring(0, value.lastIndexOf('|'))), p[7])) {
            throw new IllegalArgumentException("购票消息签名或原号不匹配");
        }
        var hold = new PurchaseReservation(Long.parseLong(p[3]), Long.parseLong(p[4]), Long.parseLong(p[2]), id);
        if (hold.userId() < 1 || hold.sessionId() < 1 || hold.reservationVersion() < 1 || p[6].isBlank()) {
            throw new IllegalArgumentException("原占用字段不完整");
        }
        return new Application(hold, Instant.parse(p[5]), p[6]);
    }

    /**
     * 每次独立计算认证码，避免多线程共享可变的 Mac 状态。
     * @param data 含用途与版本的明文
     * @return URL 安全的无填充认证码
     * @throws IllegalStateException 本机无法使用 HMAC 或当前未启用签名
     */
    private String sign(String data) {
        try {
            Mac mac = Mac.getInstance("HmacSHA256");
            mac.init(key);
            return Base64.getUrlEncoder().withoutPadding()
                    .encodeToString(mac.doFinal(data.getBytes(StandardCharsets.UTF_8)));
        } catch (GeneralSecurityException failure) {
            throw new IllegalStateException("购票凭证签名不可用", failure);
        }
    }

    /**
     * 按字节比较认证码，避免遇到不同字符就停止。
     * @param expected 本地计算值
     * @param actual 来自外部的值
     * @return 两值一致时为真
     */
    private static boolean equal(String expected, String actual) {
        return MessageDigest.isEqual(expected.getBytes(StandardCharsets.UTF_8),
                actual.getBytes(StandardCharsets.UTF_8));
    }

    /**
     * 消费者已经核实来源的原申请。
     * @param hold 原场次、账号、版本及原号
     * @param arrived 首次到达时刻
     * @param server 预占时的 Redis 实例
     */
    public record Application(PurchaseReservation hold, Instant arrived, String server) {
        /**
         * 使用原到达时刻复核售票资格，不经过新预占入口。
         * @return 原号登记命令
         */
        public SubmitPurchaseCommand command() {
            return new SubmitPurchaseCommand(hold.userId(), hold.sessionId(), hold.requestId(), arrived, true);
        }
    }
}
