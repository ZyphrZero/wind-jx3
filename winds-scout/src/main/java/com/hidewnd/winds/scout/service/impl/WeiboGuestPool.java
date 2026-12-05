package com.hidewnd.winds.scout.service.impl;

import com.hidewnd.winds.scout.service.WeiboFetchService;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.core.task.AsyncTaskExecutor;
import org.springframework.stereotype.Component;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.Optional;
import java.util.Set;
import java.util.function.BooleanSupplier;

import static com.hidewnd.winds.scout.service.WeiboMonitorPolicy.LANES;

/** 轮询租约持有者的游客会话。浏览器 I/O 在调度锁之外执行。 */
@Slf4j
@Component
@ConditionalOnProperty(name = "weibo.guest.enabled", havingValue = "true")
class WeiboGuestPool {
    private final WeiboGuestBrowser browser;
    private final WeiboFetchService fetch;
    private final AsyncTaskExecutor executor;
    private final Clock clock;
    private final ArrayDeque<WeiboGuestSession> ready = new ArrayDeque<>();
    // 会话的 Cookie 在请求期间变化，必须按对象身份归还。
    private final Set<WeiboGuestSession> borrowed = Collections.newSetFromMap(new IdentityHashMap<>());
    private Instant retryAt = Instant.MIN;
    private Instant pausedUntil = Instant.MIN;
    private long generation;
    private boolean issuing;

    WeiboGuestPool(WeiboGuestBrowser browser, WeiboFetchService fetch,
                   @Qualifier("asyncTaskExecutor") AsyncTaskExecutor executor, Clock clock) {
        this.browser = browser;
        this.fetch = fetch;
        this.executor = executor;
        this.clock = clock;
    }

    synchronized void reset() {
        generation++;
        ready.clear();
        borrowed.clear();
    }

    synchronized void maintain(String uid, BooleanSupplier hasBaseline) {
        Instant now = clock.instant();
        ready.removeIf(session -> !session.expiresAt.isAfter(now));
        if (issuing || ready.size() + borrowed.size() >= LANES || now.isBefore(retryAt)
                || now.isBefore(pausedUntil)) return;
        long owner = generation;
        issuing = true;
        try {
            executor.execute(() -> refill(uid, owner, hasBaseline));
        } catch (RuntimeException ex) {
            issuing = false;
            retryAt = now.plusSeconds(60);
            log.warn("游客会话获取任务未提交，异常类型={}", ex.getClass().getSimpleName());
        }
    }

    private void refill(String uid, long owner, BooleanSupplier hasBaseline) {
        try {
            synchronized (this) {
                if (generation != owner || clock.instant().isBefore(pausedUntil)) return;
            }
            if (!hasBaseline.getAsBoolean()) return;
            WeiboGuestSession candidate = browser.issue(uid);
            synchronized (this) {
                if (generation != owner || clock.instant().isBefore(pausedUntil)) return;
            }
            if (fetch.fetchLatest(uid, null, candidate).isEmpty()) {
                throw new IllegalStateException("游客无法读取目标博主的公开微博");
            }
            synchronized (this) {
                if (generation == owner && !clock.instant().isBefore(pausedUntil)) ready.addLast(candidate);
            }
        } catch (RuntimeException ex) {
            synchronized (this) {
                if (generation == owner) {
                    if (ex instanceof WeiboGuestRestrictedException restricted) pause(restricted.retryAfter);
                    retryAt = clock.instant().plus(Duration.ofMinutes(10));
                }
            }
            // CDP 异常文本可能包含连接令牌，仅记录类型。
            log.warn("游客会话未入队，uid={}，异常类型={}", uid, ex.getClass().getSimpleName());
        } finally {
            synchronized (this) {
                issuing = false;
            }
        }
    }

    synchronized Optional<WeiboGuestSession> acquire() {
        Instant now = clock.instant();
        if (now.isBefore(pausedUntil)) return Optional.empty();
        WeiboGuestSession session;
        while ((session = ready.pollFirst()) != null) {
            if (session.expiresAt.isAfter(now)) {
                borrowed.add(session);
                return Optional.of(session);
            }
        }
        return Optional.empty();
    }

    synchronized void release(WeiboGuestSession session) {
        if (borrowed.remove(session) && session.expiresAt.isAfter(clock.instant())) ready.addLast(session);
    }

    synchronized void pause(Instant retryAfter) {
        Instant until = clock.instant().plus(Duration.ofHours(1));
        if (retryAfter != null && retryAfter.isAfter(until)) until = retryAfter;
        if (until.isAfter(pausedUntil)) pausedUntil = until;
    }
}
