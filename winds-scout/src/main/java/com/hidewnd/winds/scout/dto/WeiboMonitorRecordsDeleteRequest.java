package com.hidewnd.winds.scout.dto;

import com.fasterxml.jackson.annotation.JsonIgnore;
import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.validation.constraints.AssertTrue;
import jakarta.validation.constraints.NotBlank;

import java.util.List;

/**
 * 批量清理微博监听记录请求参数。
 */
@Schema(description = "批量清理微博监听记录参数")
public record WeiboMonitorRecordsDeleteRequest(
        @Schema(description = "待清理记录 ID 列表，每次 1～100 条；all 为 true 或指定 beforeDays 时必须为空")
        List<@NotBlank(message = "记录ID不能为空") String> ids,
        @Schema(description = "是否清空全部监听记录")
        Boolean all,
        @Schema(description = "清理指定天数之前的监听记录，范围 1～365 天")
        Integer beforeDays) {

    @JsonIgnore
    @AssertTrue(message = "请选择 1～100 条监听记录、按天数清理（1～365 天）或清空全部")
    public boolean isValidTarget() {
        boolean allMode = Boolean.TRUE.equals(all);
        boolean beforeMode = beforeDays != null;
        boolean idsMode = ids != null && !ids.isEmpty();
        int activeModes = (allMode ? 1 : 0) + (beforeMode ? 1 : 0) + (idsMode ? 1 : 0);
        if (activeModes != 1) {
            return false;
        }
        if (beforeMode) {
            return beforeDays >= 1 && beforeDays <= 365;
        }
        return !idsMode || ids.size() <= 100;
    }
}
