package com.hidewnd.winds.scout.dto;

import java.util.List;

public record WeiboMonitorRecordsResponse(List<WeiboMonitorRecord> items, long total, int page, int pageSize) { }
