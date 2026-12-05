package com.hidewnd.winds.scout.service.impl;

import com.hidewnd.winds.scout.dto.WeiboMonitorRecord;
import com.hidewnd.winds.scout.dto.WeiboMonitorTask;
import com.hidewnd.winds.scout.dto.WeiboMonitorSnapshot;
import com.hidewnd.winds.scout.event.WeiboUpdatedEvent;
import com.hidewnd.winds.scout.exception.WeiboCookieUpdateException;
import com.hidewnd.winds.scout.exception.WeiboAccountInvalidException;
import com.hidewnd.winds.scout.model.WeiboAccount;
import com.hidewnd.winds.scout.model.WeiboBlogger;
import com.hidewnd.winds.scout.model.WeiboPost;
import com.hidewnd.winds.scout.repository.WeiboBloggerRepository;
import com.hidewnd.winds.scout.repository.WeiboPostRepository;
import com.hidewnd.winds.scout.repository.WeiboMonitorRepository;
import com.hidewnd.winds.scout.service.WeiboAccountPoolService;
import com.hidewnd.winds.scout.service.WeiboFetchService;
import com.hidewnd.winds.scout.service.WeiboMonitorService;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.core.task.AsyncTaskExecutor;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.util.ArrayDeque;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.function.IntSupplier;
import java.util.function.Supplier;

import static com.hidewnd.winds.scout.service.WeiboMonitorPolicy.*;

/** 按博主请求开始时间调度；HTTP 抓取与同 UID 的按序入库分别管理。 */
@Slf4j
@Service
public class WeiboMonitorServiceImpl implements WeiboMonitorService {
    private static final DateTimeFormatter POST_TIME = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");
    private static final Comparator<PollState> DISPATCH_ORDER = Comparator
            .comparing((PollState state) -> state.lastStarted == null ? Instant.MIN : state.lastStarted)
            .thenComparing(state -> state.uid);

    private final WeiboBloggerRepository bloggerRepository;
    private final WeiboAccountPoolService accountPool;
    private final WeiboFetchService fetchService;
    private final WeiboPostRepository postRepository;
    private final ApplicationEventPublisher eventPublisher;
    private final Clock clock;
    private final AsyncTaskExecutor executor;
    private final IntSupplier pauseSeconds;
    private final WeiboMonitorRepository monitorRepository;
    private final WeiboGuestPool guests;
    private int probeIndex;
    private Instant nextSnapshot = Instant.MIN;
    private final String leaseOwner = UUID.randomUUID().toString();
    // 调度与基线初始化持有实例锁登记 UID；工作线程只在 UID 锁内维护处理队列。
    private final Map<String, PollState> states = new HashMap<>();
    private final Instant[] nextDispatch = java.util.stream.IntStream.range(0, LANES)
            .mapToObj(index -> Instant.MIN).toArray(Instant[]::new);
    private Instant nextRefresh = Instant.MIN;
    private LocalDateTime activeSince;
    private boolean dispatchEnabled;

    @Autowired
    public WeiboMonitorServiceImpl(WeiboBloggerRepository bloggerRepository, WeiboAccountPoolService accountPool,
            WeiboFetchService fetchService, WeiboPostRepository postRepository,
            ApplicationEventPublisher eventPublisher, Clock clock,
            @Qualifier("asyncTaskExecutor") AsyncTaskExecutor executor, WeiboMonitorRepository monitorRepository,
            Optional<WeiboGuestPool> guests) {
        this(bloggerRepository, accountPool, fetchService, postRepository, eventPublisher, clock, executor,
                () -> ThreadLocalRandom.current().nextInt(16), monitorRepository, guests.orElse(null));
    }

    WeiboMonitorServiceImpl(WeiboBloggerRepository bloggerRepository, WeiboAccountPoolService accountPool,
            WeiboFetchService fetchService, WeiboPostRepository postRepository,
            ApplicationEventPublisher eventPublisher, Clock clock, AsyncTaskExecutor executor, IntSupplier pauseSeconds, WeiboMonitorRepository monitorRepository) {
        this(bloggerRepository, accountPool, fetchService, postRepository, eventPublisher, clock, executor,
                pauseSeconds, monitorRepository, null);
    }

    WeiboMonitorServiceImpl(WeiboBloggerRepository bloggerRepository, WeiboAccountPoolService accountPool,
            WeiboFetchService fetchService, WeiboPostRepository postRepository,
            ApplicationEventPublisher eventPublisher, Clock clock, AsyncTaskExecutor executor, IntSupplier pauseSeconds,
            WeiboMonitorRepository monitorRepository, WeiboGuestPool guests) {
        this.guests = guests;
        this.bloggerRepository = bloggerRepository;
        this.accountPool = accountPool;
        this.fetchService = fetchService;
        this.postRepository = postRepository;
        this.eventPublisher = eventPublisher;
        this.clock = clock;
        this.executor = executor;
        this.pauseSeconds = pauseSeconds;
        this.monitorRepository = monitorRepository;
    }

    @Scheduled(fixedDelay = 1_000L, initialDelay = 10_000L)
    @Override
    public synchronized void poll() {
        Instant now = clock.instant();
        if (!now.isBefore(nextRefresh)) {
            nextRefresh = now.plusSeconds(30);
            boolean leaseAcquired = false;
            try {
                if (!postRepository.tryAcquirePollLease(leaseOwner, now)) {
                    if (guests != null && dispatchEnabled) guests.reset();
                    dispatchEnabled = false;
                    activeSince = null;
                    log.info("微博监听暂停派发：未获得轮询租约");
                    return;
                }
                leaseAcquired = true;
                List<WeiboBlogger> bloggers = bloggerRepository.findSubscribed();
                dispatchEnabled = true;
                if (activeSince == null) activeSince = LocalDateTime.ofInstant(now, clock.getZone());
                states.values().forEach(state -> state.subscribed = false);
                for (WeiboBlogger blogger : bloggers) {
                    if (blogger.getUid() == null || !blogger.getUid().matches("\\d+")) {
                        log.warn("微博监听跳过：UID无效");
                        continue;
                    }
                    PollState state = states.computeIfAbsent(blogger.getUid(), uid -> new PollState(uid, now));
                    state.blogger = blogger;
                    state.subscribed = true;
                }
                // 取消订阅后保留仍在途的队列，避免短时间重新订阅产生第二条入库链。
                states.values().removeIf(state -> {
                    synchronized (state) {
                        return !state.subscribed && !state.fetching && !state.processing
                                && state.baselineRequests == 0 && state.pending.isEmpty();
                    }
                });
                if (guests != null && !states.isEmpty()) {
                    var subscribed = states.values().stream().filter(state -> state.subscribed)
                            .sorted(Comparator.comparing(state -> state.uid)).toList();
                    if (!subscribed.isEmpty()) {
                        var probe = subscribed.get(Math.floorMod(probeIndex++, subscribed.size()));
                        guests.maintain(probe.uid, () -> postRepository.hasPosts(probe.uid));
                    }
                }
            } catch (RuntimeException exception) {
                // 暂停派发，但不能把一次刷新故障当成新的监听起点，否则会静默过滤故障期间的新微博。
                if (guests != null) guests.reset();
                dispatchEnabled = false;
                if (leaseAcquired) publishSnapshot(now);
                log.warn("微博监听租约或订阅刷新失败，暂停派发，异常类型={}", exception.getClass().getSimpleName());
                return;
            }
        }
        // 已取得的结果继续按序处理；失去租约只停止产生新的抓取任务。
        states.values().forEach(this::startProcessing);
        if (!dispatchEnabled) return;

        List<PollState> due = states.values().stream()
                .filter(state -> state.subscribed && !state.fetching && state.baselineRequests == 0)
                .filter(state -> state.lastStarted == null || !now.isBefore(state.lastStarted.plus(POLL_INTERVAL)))
                .sorted(DISPATCH_ORDER)
                .toList();
        int index = 0;
        boolean noAccount = false;
        boolean dispatched = false;
        for (int lane = 0; lane < nextDispatch.length && index < due.size();) {
            if (now.isBefore(nextDispatch[lane])) {
                lane++;
                continue;
            }
            PollState state = due.get(index++);
            boolean preferGuest = guests != null && state.rotation == 2 && !state.checkWithLogin;
            WeiboAccount selected = preferGuest ? borrowGuest(state) : null;
            if (selected == null && !noAccount) {
                selected = accountPool.chooseAccount().orElse(null);
                noAccount = selected == null;
            }
            if (selected == null && !preferGuest && guests != null) selected = borrowGuest(state);
            if (selected == null) {
                if (guests == null) break;
                // 当前 UID 可能尚无基线，下一个到期 UID 仍可使用游客。
                continue;
            }
            WeiboAccount credential = selected;
            boolean guest = credential instanceof WeiboGuestSession;
            state.credentialSource = guest ? "guest" : "login";
            state.dispatchReason = preferGuest == guest ? "routine" : "fallback";
            WeiboBlogger blogger = state.blogger;
            LocalDateTime baselineSince = activeSince;
            state.fetching = true;
            state.currentStarted = null;
            state.accountId = credential.getId();
            dispatched = true;
            nextDispatch[lane++] = clock.instant().plusSeconds(pauseSeconds.getAsInt());
            try {
                executor.execute(() -> fetch(state, blogger, credential, baselineSince));
            } catch (RuntimeException exception) {
                state.fetching = false;
                if (credential instanceof WeiboGuestSession session) guests.release(session);
                else accountPool.releaseAccount(credential);
                log.warn("微博抓取提交失败，uid={}，异常类型={}", blogger.getUid(), exception.getClass().getSimpleName());
            }
        }
        // 提交完成后在调度线程统一采样；短请求完成后从历史记录查看。
        if (dispatched) publishSnapshot(now);
        for (PollState state : states.values()) {
            if (!state.subscribed) continue;
            Instant last = state.lastStarted == null ? state.discoveredAt : state.lastStarted;
            if (now.isAfter(last.plus(MAX_INTERVAL)) && !now.isBefore(state.nextDelayWarning)) {
                state.nextDelayWarning = now.plusSeconds(30);
                log.warn("微博监听延期，uid={}，delayMs={}，原因={}", state.uid,
                        Duration.between(last.plus(MAX_INTERVAL), now).toMillis(),
                        state.baselineRequests > 0 ? "等待基线重建" : state.fetching ? "抓取链在途或等待HTTP名额"
                                : noAccount ? "无可用抓取账号" : "等待错峰派发或调度积压");
            }
        }
        if (!now.isBefore(nextSnapshot)) {
            nextSnapshot = now.plusSeconds(10);
            publishSnapshot(now);
        }
    }

    private WeiboGuestSession borrowGuest(PollState state) {
        var session = guests.acquire().orElse(null);
        if (session == null) return null;
        try {
            if (postRepository.hasPosts(state.uid)) return session;
        } catch (RuntimeException ex) {
            log.warn("无法核实游客轮询基线，uid={}，异常类型={}", state.uid, ex.getClass().getSimpleName());
        }
        guests.release(session);
        return null;
    }

    private void publishSnapshot(Instant now) {
        try {
            var current = states.values().stream().filter(state -> state.fetching)
                    .sorted(Comparator.comparing(state -> state.uid)).map(this::taskSnapshot).toList();
            var next = states.values().stream()
                    .filter(state -> state.subscribed && !state.fetching && state.baselineRequests == 0)
                    .sorted(DISPATCH_ORDER).limit(nextDispatch.length).map(this::taskSnapshot).toList();
            monitorRepository.saveSnapshot(leaseOwner, new WeiboMonitorSnapshot(now, dispatchEnabled,
                    POLL_INTERVAL.toSeconds(), MAX_INTERVAL.toSeconds(), LANES, current, next));
            nextSnapshot = now.plusSeconds(10);
        } catch (RuntimeException exception) {
            log.warn("微博调度快照保存失败，异常类型={}", exception.getClass().getSimpleName());
        }
    }

    private WeiboMonitorTask taskSnapshot(PollState state) {
        return new WeiboMonitorTask(state.uid, state.blogger == null ? state.uid : state.blogger.getScreenName(),
                state.fetching ? state.accountId : null, state.fetching ? state.currentStarted : null,
                state.lastStarted, state.lastStarted == null ? state.discoveredAt : state.lastStarted.plus(POLL_INTERVAL),
                state.fetching ? state.currentStarted == null ? "waiting_http" : "fetching" : "queued",
                state.fetching ? state.credentialSource : null, state.fetching ? state.dispatchReason : null);
    }

    @Override
    public void initializeBaseline(String uid, Supplier<Optional<WeiboPost>> fetchBaseline) throws InterruptedException {
        PollState state;
        synchronized (this) {
            state = states.computeIfAbsent(uid, key -> new PollState(key, clock.instant()));
            synchronized (state) {
                // 与 poll 的派发和清理共享登记边界，防止等待期间删掉旧状态或派发新的抓取。
                state.baselineRequests++;
            }
        }
        boolean initializing = false;
        try {
            synchronized (state) {
                while (state.fetching || state.processing || !state.pending.isEmpty() || state.initializingBaseline) {
                    state.wait();
                }
                state.initializingBaseline = true;
                initializing = true;
            }
            // 必须先等待旧抓取结束再获取基线，仅串行写入已获取的基线仍可能颠倒快照新旧顺序。
            // 不持有实例锁或 UID 锁执行 I/O；其他 UID 的监听与处理可以继续。
            Optional<WeiboPost> baseline = fetchBaseline.get();
            if (baseline.isPresent()) postRepository.saveOrSync(baseline.get(), true);
        } finally {
            synchronized (state) {
                if (initializing) state.initializingBaseline = false;
                state.baselineRequests--;
                state.notifyAll();
            }
        }
    }

    private void fetch(PollState state, WeiboBlogger blogger, WeiboAccount account, LocalDateTime baselineSince) {
        Attempt attempt = new Attempt(blogger.getUid(), blogger.getScreenName(), account.getId(),
                clock.instant(), System.nanoTime(), state.credentialSource, state.dispatchReason);
        WeiboGuestSession guest = account instanceof WeiboGuestSession session ? session : null;
        String result = "process_failed";
        boolean queued = false;
        try {
            Optional<WeiboPost> latest;
            try {
                latest = fetchService.fetchLatest(blogger.getUid(), blogger.getScreenName(), account, startedAt -> {
                    Instant previous = state.lastStarted;
                    state.lastStarted = startedAt;
                    state.rotation = (state.rotation + 1) % 3;
                    if (guest == null) state.checkWithLogin = false;
                    state.currentStarted = startedAt;
                    attempt.startedAt = startedAt;
                    attempt.intervalMs = previous == null ? null : Duration.between(previous, startedAt).toMillis();
                    long intervalMs = previous == null ? 0 : Duration.between(previous, startedAt).toMillis();
                    log.info("微博监听请求开始，uid={}，intervalMs={}", blogger.getUid(), intervalMs);
                    if (intervalMs > MAX_INTERVAL.toMillis()) {
                        log.warn("微博监听请求间隔超限，uid={}，delayMs={}",
                                blogger.getUid(), intervalMs - MAX_INTERVAL.toMillis());
                    }
                });
            } catch (WeiboCookieUpdateException | CancellationException exception) {
                result = "interrupted";
                if (guest == null) accountPool.releaseAccount(account);
                log.warn("微博抓取中断或Cookie状态更新失败，uid={}，accountId={}，异常类型={}",
                        blogger.getUid(), account.getId(), exception.getClass().getSimpleName());
                return;
            } catch (RuntimeException exception) {
                result = "fetch_failed";
                if (guest == null) {
                    accountPool.recordFailure(account, exception);
                    if (guests != null && exception instanceof org.springframework.web.client.RestClientResponseException http
                            && http.getStatusCode().value() == 429) guests.pause(null);
                } else {
                    state.checkWithLogin = true;
                    if (exception instanceof WeiboGuestRestrictedException restricted) {
                        guests.pause(restricted.retryAfter);
                        result = "guest_restricted";
                    } else if (exception instanceof WeiboAccountInvalidException) {
                        result = "guest_login_required";
                    }
                }
                log.warn("微博请求失败，uid={}，异常类型={}", blogger.getUid(), exception.getClass().getSimpleName());
                return;
            }
            if (guest == null) accountPool.recordSuccess(account);
            if (latest.isEmpty()) {
                if (guest != null) state.checkWithLogin = true;
                result = guest == null ? "no_post" : "guest_empty";
                return;
            }
            synchronized (state) {
                state.pending.addLast(new PendingPost(latest.get(), baselineSince, System.nanoTime(), attempt));
                queued = true;
                if (state.processing || state.pending.size() > 1) {
                    log.warn("微博处理积压，uid={}，pendingCount={}", blogger.getUid(), state.pending.size());
                }
            }
        } catch (RuntimeException exception) {
            // 本地状态或入队失败不能算作上游账号失败；下一轮仍可继续抓取。
            result = "process_failed";
            log.warn("微博抓取结果处理失败，uid={}，异常类型={}", blogger.getUid(), exception.getClass().getSimpleName());
        } finally {
            if (guest != null) guests.release(guest);
            synchronized (state) {
                state.fetching = false;
                state.notifyAll();
            }
            if (!queued) finishRecord(attempt, result);
        }
        startProcessing(state);
    }

    private void startProcessing(PollState state) {
        synchronized (state) {
            if (state.processing || state.pending.isEmpty()) return;
            state.processing = true;
        }
        try {
            executor.execute(() -> processPending(state));
        } catch (RuntimeException exception) {
            synchronized (state) {
                state.processing = false;
            }
            // 提交失败保留队列，由下一次调度重试，不静默丢弃已取得的结果。
            log.warn("微博处理任务提交失败，异常类型={}", exception.getClass().getSimpleName());
        }
    }

    private void processPending(PollState state) {
        while (true) {
            PendingPost pending;
            synchronized (state) {
                if (Thread.currentThread().isInterrupted()) {
                    state.processing = false;
                    state.notifyAll();
                    return;
                }
                pending = state.pending.pollFirst();
                if (pending == null) {
                    state.processing = false;
                    state.notifyAll();
                    return;
                }
            }
            long processingAt = System.nanoTime();
            WeiboPost post = pending.post();
            String result = "process_failed";
            try {
                boolean guest = "guest".equals(pending.attempt().source);
                boolean hasBaseline;
                if (guest) {
                    var last = postRepository.findLatest(post.uid());
                    if (last.isEmpty() || last.get().publishedAt() == null || post.publishedAt() == null) {
                        state.checkWithLogin = true;
                        result = "guest_unconfirmed";
                        continue;
                    }
                    if (post.weiboId().equals(last.get().weiboId())) {
                        result = "no_change";
                        continue;
                    }
                    try {
                        if (LocalDateTime.parse(post.publishedAt(), POST_TIME)
                                .isBefore(LocalDateTime.parse(last.get().publishedAt(), POST_TIME))) {
                            state.checkWithLogin = true;
                            result = "guest_older";
                            continue;
                        }
                    } catch (DateTimeParseException ex) {
                        state.checkWithLogin = true;
                        result = "guest_unconfirmed";
                        continue;
                    }
                    hasBaseline = true;
                } else {
                    hasBaseline = postRepository.hasPosts(post.uid());
                }
                boolean historical = false;
                if (hasBaseline) {
                    try {
                        historical = !LocalDateTime.parse(post.publishedAt(), POST_TIME).isAfter(pending.baselineSince());
                    } catch (DateTimeParseException exception) {
                        historical = true;
                    }
                }
                boolean noPush = !hasBaseline || historical;
                boolean inserted = guest ? postRepository.saveGuestIfNew(post, noPush) : postRepository.saveOrSync(post, noPush);
                if (!inserted) {
                    result = "no_change";
                    log.info("微博监听无新增，uid={}，weiboId={}", post.uid(), post.weiboId());
                } else if (noPush) {
                    result = hasBaseline ? "historical" : "baseline";
                    log.info("微博已保存但不推送，uid={}，weiboId={}，原因={}",
                            post.uid(), post.weiboId(), hasBaseline ? "历史微博" : "首次基线");
                } else {
                    eventPublisher.publishEvent(new WeiboUpdatedEvent(post));
                    result = "new_post";
                    log.info("微博更新事件已发布，uid={}，weiboId={}", post.uid(), post.weiboId());
                }
            } catch (RuntimeException exception) {
                result = "process_failed";
                log.warn("微博入库或事件发布失败，uid={}，weiboId={}，异常类型={}",
                        post.uid(), post.weiboId(), exception.getClass().getSimpleName());
            } finally {
                finishRecord(pending.attempt(), result);
                log.info("微博处理耗时，uid={}，weiboId={}，processingWaitMs={}，processingMs={}", post.uid(), post.weiboId(),
                        TimeUnit.NANOSECONDS.toMillis(processingAt - pending.queuedAt()),
                        TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - processingAt));
            }
        }
    }

    private void finishRecord(Attempt attempt, String result) {
        try {
            monitorRepository.saveRecord(new WeiboMonitorRecord(UUID.randomUUID().toString(), attempt.uid, attempt.screenName,
                    attempt.accountId, attempt.startedAt, clock.instant(), result,
                    TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - attempt.startedNanos), attempt.intervalMs,
                    attempt.source, attempt.reason));
        } catch (RuntimeException exception) {
            // 观测写入失败只报告故障，不能改变账号状态或阻断推送。
            log.warn("微博监听记录保存失败，异常类型={}", exception.getClass().getSimpleName());
        }
    }

    private static final class PollState {
        private final String uid;
        // 首次基线登记时尚未有订阅；poll 读取到订阅后才填入博主资料并允许派发。
        private WeiboBlogger blogger;
        private final Instant discoveredAt;
        private boolean subscribed;
        private volatile Instant lastStarted;
        private volatile Instant currentStarted;
        private String accountId;
        private String credentialSource;
        private String dispatchReason;
        private volatile int rotation;
        private volatile boolean checkWithLogin;
        private volatile boolean fetching;
        private volatile int baselineRequests;
        private boolean initializingBaseline;
        private Instant nextDelayWarning = Instant.MIN;
        // 队列和 processing 在同一个 UID 锁内更新，锁内不执行任何 HTTP、数据库或事件 I/O。
        private final ArrayDeque<PendingPost> pending = new ArrayDeque<>();
        private boolean processing;

        private PollState(String uid, Instant discoveredAt) {
            this.uid = uid;
            this.discoveredAt = discoveredAt;
        }
    }

    private static final class Attempt {
        private final String uid;
        private final String screenName;
        private final String accountId;
        private final long startedNanos;
        private final String source;
        private final String reason;
        private Instant startedAt;
        private Long intervalMs;

        private Attempt(String uid, String screenName, String accountId, Instant startedAt, long startedNanos,
                        String source, String reason) {
            this.source = source;
            this.reason = reason;
            this.uid = uid;
            this.screenName = screenName;
            this.accountId = accountId;
            this.startedAt = startedAt;
            this.startedNanos = startedNanos;
        }
    }

    private record PendingPost(WeiboPost post, LocalDateTime baselineSince, long queuedAt, Attempt attempt) { }
}
