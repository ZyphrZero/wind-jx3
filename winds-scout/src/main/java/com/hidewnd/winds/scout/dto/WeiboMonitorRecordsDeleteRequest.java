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
        @Schema(description = "待清理记录 ID 列表，每次 1～100 条；all 为 true 时必须为空")
        List<@NotBlank(message = "记录ID不能为空") String> ids,
        @Schema(description = "是否清空全部监听记录")
        Boolean all) {

    @JsonIgnore
    @AssertTrue(message = "请选择 1～100 条监听记录，或选择清空全部")
    public boolean isValidTarget() {
        if (Boolean.TRUE.equals(all)) {
            return ids == null || ids.isEmpty();
        }
        return ids != null && !ids.isEmpty() && ids.size() <= 100;
    }
}
