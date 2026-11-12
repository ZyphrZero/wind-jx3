package com.hidewnd.winds.jx3.client;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.hidewnd.winds.jx3.config.EarthquakeProperties;
import com.hidewnd.winds.jx3.model.EarthquakeReport;

import java.io.IOException;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

public class CeicEarthquakeClient {
    private static final Duration REQUEST_TIMEOUT = Duration.ofSeconds(10);
    private final HttpClient http;
    private final ObjectMapper mapper;
    private final EarthquakeProperties properties;

    public CeicEarthquakeClient(HttpClient http, ObjectMapper mapper, EarthquakeProperties properties) {
        this.http = http;
        this.mapper = mapper;
        this.properties = properties;
    }

    public List<EarthquakeReport> fetch() {
        var pending = http.sendAsync(HttpRequest.newBuilder(properties.endpoint())
                .timeout(REQUEST_TIMEOUT).GET().build(), HttpResponse.BodyHandlers.ofByteArray());
        try {
            // Java 21 的请求超时只覆盖响应头；整段正文也必须限时，避免卡住后续轮询。
            var response = pending.get(REQUEST_TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            if (response.statusCode() != 200) {
                throw new IllegalStateException("官方地震接口 HTTP " + response.statusCode());
            }
            var root = mapper.reader().with(com.fasterxml.jackson.databind.DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS)
                    .readTree(response.body());
            if (root == null || !root.isArray() || root.isEmpty()) {
                throw new IllegalArgumentException("官方地震列表必须为非空数组");
            }
            // 整批校验成功才交给存档，避免损坏响应被当作完整首次基线。
            List<EarthquakeReport> reports = new ArrayList<>();
            for (var item : root) {
                reports.add(EarthquakeReport.fromCeic(item));
            }
            return reports;
        } catch (TimeoutException exception) {
            pending.cancel(true);
            throw new IllegalStateException("官方地震采集超时（10 秒，含响应正文）", exception);
        } catch (InterruptedException exception) {
            pending.cancel(true);
            Thread.currentThread().interrupt();
            throw new IllegalStateException("官方地震采集被中断", exception);
        } catch (ExecutionException exception) {
            throw new IllegalStateException("官方地震采集失败", exception.getCause());
        } catch (IOException exception) {
            throw new IllegalStateException("官方地震采集失败", exception);
        }
    }
}
