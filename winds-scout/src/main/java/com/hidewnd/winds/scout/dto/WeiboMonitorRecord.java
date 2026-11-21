package com.hidewnd.winds.scout.dto;

import org.springframework.data.annotation.Id;
import java.time.Instant;

public record WeiboMonitorRecord(@Id String id, String uid, String screenName, String accountId,
        Instant startedAt, Instant finishedAt, String result, long durationMs, Long intervalMs) { }
