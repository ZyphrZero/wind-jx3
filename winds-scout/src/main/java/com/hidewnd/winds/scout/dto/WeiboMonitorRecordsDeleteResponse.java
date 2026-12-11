package com.hidewnd.winds.scout.dto;

import io.swagger.v3.oas.annotations.media.Schema;

/**
 * 批量清理微博监听记录结果。
 */
@Schema(description = "批量清理微博监听记录结果")
public record WeiboMonitorRecordsDeleteResponse(
        @Schema(description = "实际清理的记录条数")
        long deletedCount) {
}
