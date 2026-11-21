package com.hidewnd.winds.scout.dto;

import java.time.Instant;

public record WeiboMonitorTask(String uid, String screenName, String accountId, Instant startedAt,
        Instant lastStartedAt, Instant dueAt, String phase) { }
