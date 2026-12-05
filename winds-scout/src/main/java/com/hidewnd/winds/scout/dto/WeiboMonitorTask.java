package com.hidewnd.winds.scout.dto;

import java.time.Instant;

public record WeiboMonitorTask(String uid, String screenName, String accountId, Instant startedAt,
        Instant lastStartedAt, Instant dueAt, String phase, String credentialSource, String dispatchReason) {
    public WeiboMonitorTask {
        if (credentialSource == null && accountId != null) credentialSource = "login";
        if (dispatchReason == null && credentialSource != null) dispatchReason = "routine";
    }

    public WeiboMonitorTask(String uid, String screenName, String accountId, Instant startedAt,
        Instant lastStartedAt, Instant dueAt, String phase) {
        this(uid, screenName, accountId, startedAt, lastStartedAt, dueAt, phase, null, null);
    }
}
