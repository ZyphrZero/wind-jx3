package com.hidewnd.winds.scout.service.impl;

import com.hidewnd.winds.scout.model.WeiboCookie;
import com.microsoft.playwright.Browser;
import com.microsoft.playwright.BrowserContext;
import com.microsoft.playwright.BrowserType;
import com.microsoft.playwright.Page;
import com.microsoft.playwright.Playwright;
import com.microsoft.playwright.Response;
import com.microsoft.playwright.TimeoutError;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

import java.net.URI;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Instant;
import java.util.Map;
import java.util.concurrent.ThreadLocalRandom;

@Slf4j
@Component
@ConditionalOnProperty(name = "weibo.guest.enabled", havingValue = "true")
class WeiboGuestBrowser {
    private final String endpoint;
    private final String token;
    private final Clock clock;

    WeiboGuestBrowser(@Value("${weibo.guest.cdp-url:ws://127.0.0.1:3000/chromium}") String endpoint,
                     @Value("${WEIBO_BROWSERLESS_TOKEN}") String token, Clock clock) {
        URI uri = URI.create(endpoint);
        if (!("ws".equals(uri.getScheme()) || "wss".equals(uri.getScheme())) || uri.getHost() == null
                || uri.getUserInfo() != null || uri.getQuery() != null || uri.getFragment() != null || token.isBlank()) {
            throw new IllegalArgumentException("请配置浏览器 WebSocket 地址和独立令牌");
        }
        this.endpoint = endpoint;
        this.token = token;
        this.clock = clock;
    }

    WeiboGuestSession issue(String uid) {
        String url = endpoint + "?token=" + URLEncoder.encode(token, StandardCharsets.UTF_8);
        try (Playwright driver = Playwright.create(new Playwright.CreateOptions()
                .setEnv(Map.of("PLAYWRIGHT_SKIP_BROWSER_DOWNLOAD", "1")));
             Browser browser = driver.chromium().connectOverCDP(url,
                     new BrowserType.ConnectOverCDPOptions().setTimeout(15_000));
             BrowserContext context = browser.newContext()) {
            return readPublicSession(context, uid);
        }
    }

    WeiboGuestSession readPublicSession(BrowserContext context, String uid) {
        Page page = context.newPage();
        page.setDefaultTimeout(15_000);
        Response response = page.navigate("https://m.weibo.cn/u/" + uid);
        if (response == null || !response.ok()) {
            log.warn("游客公开主页未返回成功响应，uid={}，status={}", uid, response == null ? null : response.status());
            if (response != null && response.status() >= 500) throw new IllegalStateException("微博公开页面暂不可用");
            throw new WeiboGuestRestrictedException(WeiboGuestRestrictedException.retryAfter(
                    response == null ? null : response.headers().get("retry-after"), clock));
        }
        URI landing = URI.create(page.url());
        if ("visitor.passport.weibo.cn".equals(landing.getHost()) || "passport.weibo.com".equals(landing.getHost())
                && landing.getPath().startsWith("/visitor/")) {
            // 官网页面可能自行跳转，等待原网页完成导航；需要登录或验证时终止。
            try {
                page.waitForURL(url -> !landing.getHost().equals(URI.create(url).getHost()));
            } catch (TimeoutError expired) {
                log.warn("游客公开主页等待自然跳转超时，uid={}", uid);
                throw new WeiboGuestRestrictedException(null);
            }
        }
        URI target = URI.create(page.url());
        if (!("m.weibo.cn".equals(target.getHost()) || "weibo.com".equals(target.getHost())
                || "www.weibo.com".equals(target.getHost())) || !target.getPath().equals("/u/" + uid)) {
            log.warn("游客未到达目标公开主页，uid={}", uid);
            throw new WeiboGuestRestrictedException(null);
        }
        if (context.cookies("https://m.weibo.cn/api/container/getIndex").isEmpty()) {
            throw new IllegalStateException("公开页面未下发时间线可用的游客 Cookie");
        }
        var session = new WeiboGuestSession((String) page.evaluate("navigator.userAgent"),
                clock.instant().plusSeconds(ThreadLocalRandom.current().nextLong(48 * 3600, 72 * 3600 + 1)));
        for (var cookie : context.cookies()) {
            boolean hostOnly = !cookie.domain.startsWith(".");
            String domain = hostOnly ? cookie.domain : cookie.domain.substring(1);
            if (!("m.weibo.cn".equals(domain) || "weibo.cn".equals(domain)
                    || "card.weibo.com".equals(domain) || "weibo.com".equals(domain))) continue;
            session.getCookies().add(new WeiboCookie(cookie.name, cookie.value, domain, cookie.path,
                    cookie.expires != null && cookie.expires > 0 ? Instant.ofEpochSecond(cookie.expires.longValue()) : null,
                    hostOnly, cookie.secure, cookie.httpOnly, false));
        }
        return session;
    }
}
