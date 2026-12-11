package com.hidewnd.winds.scout.dto;

import io.swagger.v3.oas.annotations.media.Schema;

/**
 * 微博博主模糊搜索结果。
 */
@Schema(description = "微博博主模糊搜索候选")
public record BloggerSearchResult(
        @Schema(description = "微博 UID", example = "1761587065")
        String uid,
        @Schema(description = "博主显示名称", example = "剑网3官方微博")
        String screenName,
        @Schema(description = "博主头像地址")
        String avatar) {
}
