package com.hidewnd.winds.scout.service;

import java.time.Duration;

/** 调度和管理视图共用的实际派发参数。 */
public final class WeiboMonitorPolicy {
    public static final Duration POLL_INTERVAL = Duration.ofSeconds(150);
    public static final Duration MAX_INTERVAL = Duration.ofSeconds(180);
    public static final int LANES = 2;
    private WeiboMonitorPolicy() { }
}
