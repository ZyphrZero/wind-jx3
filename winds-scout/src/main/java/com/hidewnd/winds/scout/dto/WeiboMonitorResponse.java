package com.hidewnd.winds.scout.dto;

import java.time.Instant;
import java.util.List;

public record WeiboMonitorResponse(Instant checkedAt, boolean dispatchEnabled, boolean stale,
        long pollIntervalSeconds, long maxIntervalSeconds, int lanes, List<BloggerResponse> bloggers,
        List<WeiboMonitorTask> current, List<WeiboMonitorTask> next) { }
