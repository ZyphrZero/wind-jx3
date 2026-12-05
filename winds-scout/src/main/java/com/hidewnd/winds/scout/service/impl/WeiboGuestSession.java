package com.hidewnd.winds.scout.service.impl;

import com.hidewnd.winds.scout.model.WeiboAccount;

import java.time.Instant;
import java.util.ArrayList;

/** 仅在进程中借用的 Cookie 容器。游客不持有 Mongo 账号 ID。 */
final class WeiboGuestSession extends WeiboAccount {
    final String userAgent;
    final Instant expiresAt;

    WeiboGuestSession(String userAgent, Instant expiresAt) {
        this.userAgent = userAgent;
        this.expiresAt = expiresAt;
        setCookies(new ArrayList<>());
    }
}
