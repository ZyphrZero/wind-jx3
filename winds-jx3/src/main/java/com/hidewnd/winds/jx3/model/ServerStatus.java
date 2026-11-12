package com.hidewnd.winds.jx3.model;

import java.time.Instant;

/** 已保存且仍有效的区服状态；时间仅在 HTTP 边界转换为兼容字段。 */
public record ServerStatus(String server, String zone, boolean open, Instant openedAt, Instant closedAt) {}
