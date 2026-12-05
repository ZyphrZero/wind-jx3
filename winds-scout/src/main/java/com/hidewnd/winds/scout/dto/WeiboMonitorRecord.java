package com.hidewnd.winds.scout.dto;

import org.springframework.data.annotation.Id;
import java.time.Instant;

public record WeiboMonitorRecord(@Id String id, String uid, String screenName, String accountId,
        Instant startedAt, Instant finishedAt, String result, long durationMs, Long intervalMs, String credentialSource, String dispatchReason) {
    public WeiboMonitorRecord {
        if (credentialSource == null) credentialSource = "login";
        if (dispatchReason == null) dispatchReason = "routine";
    }

    public WeiboMonitorRecord(String id, String uid, String screenName, String accountId,
        Instant startedAt, Instant finishedAt, String result, long durationMs, Long intervalMs) {
        this(id, uid, screenName, accountId, startedAt, finishedAt, result, durationMs, intervalMs, null, null);
    }
}
