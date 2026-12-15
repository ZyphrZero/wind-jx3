package com.hidewnd.winds.scout.controller;

import com.hidewnd.winds.common.base.response.R;
import com.hidewnd.winds.scout.config.WeiboAccountManagement;
import com.hidewnd.winds.scout.dto.*;
import com.hidewnd.winds.scout.service.WeiboMonitorPolicy;
import com.hidewnd.winds.scout.exception.ScoutApiException;
import com.hidewnd.winds.scout.repository.WeiboBloggerRepository;
import com.hidewnd.winds.scout.repository.WeiboMonitorRepository;
import io.swagger.v3.oas.annotations.Operation;
import jakarta.validation.Valid;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.*;

import java.time.Clock;
import java.time.Duration;
import java.util.List;

/** 管理员读取全局监听范围，查询接口不触发微博抓取。 */
@RestController
@RequestMapping("/scout/weibo/monitor")
public class WeiboMonitorController {
    private final WeiboMonitorRepository monitor;
    private final WeiboBloggerRepository bloggers;
    private final Clock clock;

    public WeiboMonitorController(WeiboMonitorRepository monitor, WeiboBloggerRepository bloggers, Clock clock) {
        this.monitor = monitor;
        this.bloggers = bloggers;
        this.clock = clock;
    }

    @GetMapping
    @WeiboAccountManagement
    @Operation(summary = "全局微博监听调度快照")
    public R<WeiboMonitorResponse> snapshot() {
        WeiboMonitorSnapshot snapshot = monitor.snapshot();
        boolean stale = snapshot == null || snapshot.checkedAt() == null
                || Duration.between(snapshot.checkedAt(), clock.instant()).compareTo(Duration.ofSeconds(30)) > 0;
        return R.successByObj(new WeiboMonitorResponse(snapshot == null ? null : snapshot.checkedAt(),
                snapshot != null && snapshot.dispatchEnabled(), stale,
                snapshot == null ? WeiboMonitorPolicy.POLL_INTERVAL.toSeconds() : snapshot.pollIntervalSeconds(),
                snapshot == null ? WeiboMonitorPolicy.MAX_INTERVAL.toSeconds() : snapshot.maxIntervalSeconds(),
                snapshot == null ? WeiboMonitorPolicy.LANES : snapshot.lanes(),
                bloggers.findSubscribed().stream().map(BloggerResponse::from).toList(),
                snapshot == null ? List.of() : snapshot.current(), snapshot == null ? List.of() : snapshot.next()));
    }

    @GetMapping("/records")
    @WeiboAccountManagement
    @Operation(summary = "最近七天逐次监听记录")
    public R<WeiboMonitorRecordsResponse> records(@RequestParam(name = "page", defaultValue = "1") int page,
            @RequestParam(name = "pageSize", defaultValue = "10") int pageSize) {
        if (page < 1 || pageSize < 1 || pageSize > 100) {
            throw new ScoutApiException(HttpStatus.BAD_REQUEST, "分页参数无效");
        }
        return R.successByObj(new WeiboMonitorRecordsResponse(monitor.records(page, pageSize), monitor.countRecords(), page, pageSize));
    }

    @DeleteMapping("/records")
    @WeiboAccountManagement
    @Operation(summary = "批量清理监听记录")
    public R<WeiboMonitorRecordsDeleteResponse> deleteRecords(@Valid @RequestBody WeiboMonitorRecordsDeleteRequest request) {
        long deleted;
        if (Boolean.TRUE.equals(request.all())) {
            deleted = monitor.deleteAllRecords();
        } else if (request.beforeDays() != null) {
            deleted = monitor.deleteRecordsBefore(request.beforeDays());
        } else {
            deleted = monitor.deleteRecords(request.ids());
        }
        return R.successByObj(new WeiboMonitorRecordsDeleteResponse(deleted));
    }
}
