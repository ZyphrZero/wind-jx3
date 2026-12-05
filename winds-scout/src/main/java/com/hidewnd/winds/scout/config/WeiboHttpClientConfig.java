package com.hidewnd.winds.scout.config;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.http.client.JdkClientHttpRequestFactory;
import java.net.http.HttpClient;
import java.time.Duration;
import org.springframework.context.annotation.Configuration;
import org.springframework.http.client.SimpleClientHttpRequestFactory;
import org.springframework.web.client.RestClient;

/**
 * 微博移动端接口客户端配置，统一设置连接和读取超时。
 */
@Configuration
public class WeiboHttpClientConfig {

    /**
     * 创建微博专用 RestClient。
     *
     * @param builder Spring 提供的 RestClient 构建器
     * @return 配置超时后的微博 HTTP 客户端
     */
    @Bean("weiboRestClient")
    public RestClient weiboRestClient(RestClient.Builder builder) {
        SimpleClientHttpRequestFactory requestFactory = new SimpleClientHttpRequestFactory();
        requestFactory.setConnectTimeout(10_000);
        requestFactory.setReadTimeout(15_000);
        return builder.requestFactory(requestFactory).build();
    }

    /** 游客登录或验证跳转需要交回调度处理，Cookie 只发送给原始匹配地址。 */
    @Bean("weiboGuestRestClient")
    @ConditionalOnProperty(name = "weibo.guest.enabled", havingValue = "true")
    public RestClient weiboGuestRestClient(RestClient.Builder builder) {
        var client = HttpClient.newBuilder().followRedirects(HttpClient.Redirect.NEVER)
                .connectTimeout(Duration.ofSeconds(10)).build();
        var factory = new JdkClientHttpRequestFactory(client);
        factory.setReadTimeout(Duration.ofSeconds(15));
        return builder.requestFactory(factory).build();
    }
}
