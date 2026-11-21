package com.hidewnd.winds.scout.dto;

import java.time.Instant;
import java.util.List;

public record WeiboMonitorSnapshot(Instant checkedAt, boolean dispatchEnabled, long pollIntervalSeconds,
        long maxIntervalSeconds, int lanes, List<WeiboMonitorTask> current, List<WeiboMonitorTask> next) { }
