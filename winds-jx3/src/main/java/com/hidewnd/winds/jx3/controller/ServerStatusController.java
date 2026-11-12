package com.hidewnd.winds.jx3.controller;

import com.hidewnd.winds.jx3.service.ServerMonitorService;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.http.CacheControl;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.method.annotation.MethodArgumentTypeMismatchException;
import org.springframework.web.server.ResponseStatusException;

import java.time.Instant;
import java.util.Map;

/** 此接口兼容 JX3API；本控制器的异常不能落入全局 R/obj 响应。 */
@Slf4j
@RestController
public class ServerStatusController {
    private final ObjectProvider<ServerMonitorService> monitor;

    public ServerStatusController(ObjectProvider<ServerMonitorService> monitor) {
        this.monitor = monitor;
    }

    @GetMapping("/server/status/check")
    public ResponseEntity<StatusResponse> query(
            @RequestParam(name = "server", defaultValue = "") String server,
            @RequestParam(name = "type", defaultValue = "1") int type) {
        String name = server.strip();
        if (type != 1 || name.equals("体服") || name.equals("体验服")) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "仅支持正式服 type=1 状态查询");
        }
        ServerMonitorService service = monitor.getIfAvailable();
        if (service == null) {
            throw new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE, "区服监测未启用，请稍后重试");
        }
        var data = service.queryStatus(name).stream().map(status -> new StatusData(
                status.server(), status.openedAt() == null ? 0 : status.openedAt().getEpochSecond(),
                status.closedAt() == null ? 0 : status.closedAt().getEpochSecond(),
                status.open() ? 1 : 0, status.zone())).toList();
        return ResponseEntity.ok().cacheControl(CacheControl.noStore()).body(new StatusResponse(
                200, "success", !name.isEmpty() && data.isEmpty() ? Map.of() : data, Instant.now().getEpochSecond()));
    }

    @ExceptionHandler(Exception.class)
    public ResponseEntity<StatusResponse> failure(Exception error) {
        int code;
        String message;
        if (error instanceof ResponseStatusException status) {
            code = status.getStatusCode().value();
            message = status.getReason();
        } else if (error instanceof MethodArgumentTypeMismatchException) {
            code = 400;
            message = "type 必须为整数 1";
        } else {
            code = 500;
            message = "开服状态查询失败，请稍后重试";
            log.error("开服状态查询异常", error);
        }
        return ResponseEntity.status(code).cacheControl(CacheControl.noStore()).body(
                new StatusResponse(code, message, Map.of(), Instant.now().getEpochSecond()));
    }

    public record StatusResponse(int code, String msg, Object data, long time) {}
    public record StatusData(String server, long lasttime, long shuttime, int status, String zone) {}
}
