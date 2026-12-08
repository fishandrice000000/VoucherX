package com.bethere.identity;

/** 发布场次或验证入场凭证的主办方的 HTTP 身份契约。认证拦截器在读取业务正文前写入可信编号。 */
public interface AuthenticatedOrganizer {

    /** 当前认证主体在票务主库中的编号。 */
    String ORGANIZER_ID = "bethere.organizerId";
}
