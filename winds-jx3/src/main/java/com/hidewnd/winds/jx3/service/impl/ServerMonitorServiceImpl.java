package com.hidewnd.winds.jx3.service.impl;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.hidewnd.winds.jx3.client.OfficialClient;
import com.hidewnd.winds.jx3.client.TcpServerProbe;
import com.hidewnd.winds.jx3.event.Jx3Event;
import com.hidewnd.winds.jx3.event.Jx3EventFactory;
import com.hidewnd.winds.jx3.event.ServerEventData;
import com.hidewnd.winds.jx3.model.GameServer;
import com.hidewnd.winds.jx3.model.ProbeStatus;
import com.hidewnd.winds.jx3.model.ServerOpening;
import com.hidewnd.winds.jx3.model.ServerProbeResult;
import com.hidewnd.winds.jx3.model.ServerStateTracker;
import com.hidewnd.winds.jx3.model.ServerStatus;
import com.hidewnd.winds.jx3.model.ServerTransition;
import com.hidewnd.winds.jx3.parser.ServerListParser;
import com.hidewnd.winds.jx3.repository.Jx3RecordRepository;
import com.hidewnd.winds.jx3.service.ServerMonitorService;
import com.hidewnd.winds.jx3.support.Jx3Time;

import jakarta.annotation.PreDestroy;

import lombok.extern.slf4j.Slf4j;

import org.springframework.context.ApplicationEventPublisher;
import org.springframework.http.HttpStatus;
import org.springframework.web.server.ResponseStatusException;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorCompletionService;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicLong;

/** 编排清单刷新、网关探测、状态确认与持久化后的事件发布。 */
@Slf4j
public class ServerMonitorServiceImpl implements ServerMonitorService {
    private static final Duration OPENING_DEDUP_WINDOW = Duration.ofMinutes(10);
    private static final Duration STATUS_MAX_AGE = Duration.ofSeconds(60);
    private final OfficialClient client;
    private final Jx3RecordRepository repository;
    private final ApplicationEventPublisher publisher;
    private final ObjectMapper mapper;
    private final Clock clock;
    private final TcpServerProbe probe;
    private final Executor executor;
    private final Map<String, ServerState> states = new HashMap<>();
    private final AtomicLong sequence = new AtomicLong();
    private final Object refreshLock = new Object();
    private final Map<ServerOpening, CompletableFuture<Void>> openingTasks = new ConcurrentHashMap<>();
    private volatile boolean stopped;
    private List<GameServer> servers = List.of();
    private Instant nextRefreshAt;

    public ServerMonitorServiceImpl(
            OfficialClient client,
            Jx3RecordRepository repository,
            ApplicationEventPublisher publisher,
            ObjectMapper mapper,
            Clock clock,
            TcpServerProbe probe,
            Executor executor) {
        this.client = client;
        this.repository = repository;
        this.publisher = publisher;
        this.mapper = mapper;
        this.clock = clock;
        this.probe = probe;
        this.executor = executor;
    }

    @Override
    public synchronized List<ServerStatus> queryStatus(String name) {
        if (stopped || nextRefreshAt == null) {
            throw new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE, "区服监测尚未就绪，请稍后重试");
        }
        List<GameServer> matches = servers.stream()
                .filter(server -> name.isEmpty() || server.serverName().equals(name) || server.aliases().contains(name))
                .sorted(Comparator.comparing(GameServer::zoneName).thenComparing(GameServer::serverName))
                .toList();
        if (!name.isEmpty() && matches.size() > 1) {
            throw new ResponseStatusException(HttpStatus.CONFLICT, "区服名称存在歧义，请使用主服务器名称");
        }
        Instant now = clock.instant();
        List<ServerStatus> result = new ArrayList<>();
        for (GameServer server : matches) {
            // 查询不能调用 stateFor：它会恢复存档，而且历史状态不代表当前仍然有效。
            ServerState state = states.get(server.endpoint());
            if (state == null || state.lastVerifiedAt == null
                    || now.isAfter(state.lastVerifiedAt.plus(STATUS_MAX_AGE))) {
                throw new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE,
                        "暂时无法确认" + server.serverName() + "的开服状态，请稍后重试");
            }
            result.add(new ServerStatus(server.serverName(), server.zoneName(),
                    "reachable".equals(state.lastSavedStatus), state.lastOpeningAt, state.lastClosingAt));
        }
        return List.copyOf(result);
    }

    @Override
    public void poll() {
        List<GameServer> snapshot = serverSnapshot();
        // 每个网关独立进行有超时的 TCP 探测，按完成顺序处理，避免慢网关阻塞快网关推送。
        var completed = new ExecutorCompletionService<ProbeObservation>(executor);
        List<Future<ProbeObservation>> pending = new ArrayList<>();
        try {
            for (GameServer server : snapshot) {
                long ticket = sequence.incrementAndGet();
                pending.add(completed.submit(() -> {
                    ServerProbeResult result = probe.check(server);
                    return new ProbeObservation(server, result, clock.instant(), ticket);
                }));
            }
            // 只暂存超时，同一轮的其他结果仍可立即确认并推送。
            List<ProbeObservation> timeouts = new ArrayList<>();
            for (int index = 0; index < snapshot.size(); index++) {
                ProbeObservation observation = completed.take().get();
                if (observation.result().status() == ProbeStatus.TIMEOUT) {
                    timeouts.add(observation);
                } else {
                    acceptProbe(observation);
                }
            }
            if (timeouts.size() >= 2 && !probe.canReachInternet()) {
                log.warn("同轮 {} 个区服网关超时，两个公网地址均无法连接，本轮超时不参与维护判定", timeouts.size());
                synchronized (this) {
                    for (ProbeObservation timeout : timeouts) {
                        ServerState state = states.get(timeout.server().endpoint());
                        if (state != null && timeout.ticket() >= state.sequence) {
                            state.tracker.observe(ProbeStatus.UNKNOWN, timeout.observedAt());
                        }
                    }
                }
            } else {
                timeouts.forEach(this::acceptProbe);
            }
        } catch (InterruptedException exception) {
            interruptCandidates();
            Thread.currentThread().interrupt();
            throw new IllegalStateException("区服探测被中断", exception);
        } catch (ExecutionException exception) {
            interruptCandidates();
            throw new IllegalStateException("区服探测异常", exception.getCause());
        } finally {
            pending.forEach(future -> future.cancel(true));
        }
    }

    private synchronized void acceptProbe(ProbeObservation observation) {
        if (stopped) {
            return;
        }
        GameServer server = observation.server();
        ServerProbeResult result = observation.result();
        Instant observedAt = observation.observedAt();
        long ticket = observation.ticket();
        ServerState current = stateFor(server);
        // 核验和轮询共享状态；较早启动但较晚返回的探测不得覆盖新结论。
        if (ticket < current.sequence) {
            return;
        }
        ServerStateTracker tracker = current.tracker;
        String previousStatus = tracker.getConfirmedStatus();
        ProbeStatus previousProbe = tracker.getLastProbeStatus();
        ServerTransition transition = tracker.observe(result.status(), observedAt);
        // 明确结果也要可追踪，否则线上只剩无关网关的超时日志，无法区分漏检测和漏投递。
        log.debug("区服探测完成，大区={}，服务器={}，地址={}，结果={}，已确认状态={}，耗时={}ms",
                server.zoneName(), server.serverName(), server.endpoint(), result.status(),
                previousStatus, result.elapsedMillis());
        if (result.status() == ProbeStatus.UNKNOWN) {
            log.warn(
                    "区服探测结果未知，大区={}，服务器={}，地址={}，耗时={}ms，异常类型={}，原因={}；不据此判断维护",
                    server.zoneName(),
                    server.serverName(),
                    server.endpoint(),
                    result.elapsedMillis(),
                    result.failureType(),
                    result.detail());
            return;
        }
        if (previousProbe != result.status()) {
            log.info("区服直连 TCP 探测结果，大区={}，服务器={}，地址={}，结果={}，上次结果={}，耗时={}ms",
                    server.zoneName(), server.serverName(), server.endpoint(), result.status(),
                    previousProbe, result.elapsedMillis());
        }
        if (previousStatus == null && transition == null) {
            return;
        }
        String status = transition == null ? previousStatus : transition.status();
        boolean changed = previousStatus != null && transition != null;
        var state = mapper.createObjectNode().put("status", status);
        state.set("server", mapper.valueToTree(server));
        Instant openingAt = changed && status.equals("reachable")
                ? observedAt : current.lastOpeningAt;
        if (openingAt != null) {
            state.put("lastOpeningAt", Jx3Time.format(openingAt));
        }
        Instant closingAt = changed && status.equals("unreachable")
                ? transition.observed() : current.lastClosingAt;
        state.put("lastClosingAt", Jx3Time.format(closingAt));
        Jx3Event event =
                !changed
                        ? null
                        : Jx3EventFactory.createServerEvent(
                                UUID.randomUUID().toString(),
                                transition.observed(),
                                clock.instant(),
                                server,
                                tracker.getConfirmedStatus(),
                                status);
        boolean inserted =
                repository.save(
                        "server:" + server.zoneId() + ":" + server.serverName(), state, event);
        current.lastOpeningAt = openingAt;
        current.lastClosingAt = closingAt;
        current.lastSavedStatus = status;
        // 单次反向候选不能延长旧结论；只有已保存且与本次明确探测一致的状态才续期。
        if ((result.status() == ProbeStatus.REACHABLE) == status.equals("reachable")) {
            current.lastVerifiedAt = observedAt;
        }
        if (transition != null) {
            // 基线与后续变化都在保存后提交；失败不能留下可参与推送判断的假基线。
            current.sequence = ticket;
            tracker.confirm(status);
        }
        if (previousStatus == null) {
            log.info("区服基线已建立，大区={}，服务器={}，地址={}，状态={}；首次确认不推送",
                    server.zoneName(), server.serverName(), server.endpoint(), status);
        }
        if (changed) {
            if (inserted) {
                log.info("区服状态变化已保存，大区={}，服务器={}，地址={}，状态={}->{}，事件={}",
                        server.zoneName(), server.serverName(), server.endpoint(),
                        previousStatus, status, event.eventId());
                publisher.publishEvent(event);
            } else {
                log.info("区服状态变化记录已存在，服务器={}，状态={}->{}；不重复推送",
                        server.serverName(), previousStatus, status);
            }
        }
    }

    private void refreshServers(Instant now) {
        List<GameServer> updated;
        try {
            updated = ServerListParser.parse(client.fetchServerList());
        } catch (RuntimeException exception) {
            synchronized (this) {
                if (servers.isEmpty()) {
                    throw exception;
                }
                // 清单刷新故障不等于网关状态未知；保留有效清单和候选状态，一分钟后重试刷新。
                nextRefreshAt = now.plusSeconds(60);
                log.warn("官方区服清单刷新失败，继续探测上次有效清单，数量={}，下次刷新={}",
                        servers.size(), nextRefreshAt, exception);
            }
            return;
        }
        synchronized (this) {
            states.keySet().retainAll(updated.stream().map(GameServer::endpoint).toList());
            servers = updated;
            nextRefreshAt = now.plusSeconds(3600);
            log.info("官方区服清单已刷新，网关数={}，下次刷新={}", servers.size(), nextRefreshAt);
        }
    }

    private List<GameServer> serverSnapshot() {
        synchronized (refreshLock) {
            Instant now = clock.instant();
            synchronized (this) {
                if (nextRefreshAt != null && now.isBefore(nextRefreshAt)) {
                    return servers;
                }
            }
            // 清单请求只串行化清单刷新，不阻塞已有网关的核验结果提交。
            refreshServers(now);
            synchronized (this) {
                return servers;
            }
        }
    }

    private synchronized void interruptCandidates() {
        states.values().forEach(state -> state.tracker.observe(ProbeStatus.UNKNOWN, clock.instant()));
    }

    /** 通知登记交给共享执行器，WS 回调不等待数据库。 */
    @Override
    public CompletableFuture<Void> verifyOpening(ServerOpening opening) {
        if (GameServer.excludedFromMonitoring(opening.zone(), opening.server())) {
            return CompletableFuture.completedFuture(null);
        }
        if (stopped) {
            return CompletableFuture.failedFuture(new IllegalStateException("开服监听已停止"));
        }
        // 在进入执行器或等待持久化锁之前记录接收时间，排队和慢保存不能延长有效期。
        Instant receivedAt = clock.instant();
        // 接收线程不获取持久化锁，慢数据库不能阻塞 WS 接收与心跳。
        CompletableFuture<Void> task = new CompletableFuture<>();
        CompletableFuture<Void> existing = openingTasks.putIfAbsent(opening, task);
        if (existing != null) {
            return existing;
        }
        if (stopped) {
            openingTasks.remove(opening, task);
            task.cancel(false);
            return task;
        }
        try {
            executor.execute(() -> {
                try {
                    if (!task.isCancelled()) {
                        verifyOpeningNow(opening, receivedAt);
                    }
                    task.complete(null);
                } catch (RuntimeException exception) {
                    task.completeExceptionally(exception);
                } finally {
                    openingTasks.remove(opening, task);
                }
            });
        } catch (RuntimeException exception) {
            openingTasks.remove(opening, task);
            task.completeExceptionally(exception);
        }
        return task;
    }

    private synchronized void verifyOpeningNow(ServerOpening opening, Instant receivedAt) {
        // 只使用已有清单补充身份；没有清单时按通知中的区服登记，不等待官网请求。
        if (stopped) {
            throw new IllegalStateException("开服监听已停止");
        }
        List<GameServer> matches = servers.stream()
                .filter(server -> server.zoneName().equals(opening.zone())
                        && (server.serverName().equals(opening.server()) || server.aliases().contains(opening.server())))
                .toList();
        if (matches.size() != 1) {
            log.warn("第三方开服通知无法唯一匹配正式服，大区={}，服务器={}，匹配数={}",
                    opening.zone(), opening.server(), matches.size());
            publishUnresolvedOpening(opening);
            return;
        }
        acceptOpening(matches.getFirst(), opening, receivedAt);
    }

    private synchronized void acceptOpening(GameServer server, ServerOpening opening, Instant receivedAt) {
        if (stopped) {
            throw new IllegalStateException("开服监听已停止");
        }
        ServerState current = stateFor(server);
        if (isDuplicateOpening(opening, current.lastOpeningAt, current.lastSavedStatus)) {
            log.info("合并重复开服通知，服务器={}，事件时间={}，已登记开服时间={}",
                    server.serverName(), Jx3Time.format(opening.time()), Jx3Time.format(current.lastOpeningAt));
            return;
        }
        // 三方有效通知直接作为开服依据；TCP 轮询独立继续，不阻塞或否决通知。
        long ticket = sequence.incrementAndGet();
        Jx3Event event = new Jx3Event("jx3.server.changed", UUID.randomUUID().toString(),
                Jx3Time.format(opening.time()), opening.message(),
                new ServerEventData(server.zoneId(), server.zoneName(), server.serverName(), server.aliases(),
                        current.tracker.getConfirmedStatus(), "reachable", "jx3api", null));
        var state = mapper.createObjectNode().put("status", "reachable")
                .put("lastOpeningAt", Jx3Time.format(opening.time()))
                .put("lastClosingAt", Jx3Time.format(current.lastClosingAt));
        state.set("server", mapper.valueToTree(server));
        boolean inserted = repository.save("server:" + server.zoneId() + ":" + server.serverName(), state, event);
        // 保存成功后才推进状态并清除旧维护候选，迟到的旧探测不得覆盖开服通知。
        current.tracker.observe(ProbeStatus.UNKNOWN, clock.instant());
        current.tracker.confirm("reachable");
        current.lastOpeningAt = opening.time();
        current.lastSavedStatus = "reachable";
        current.lastVerifiedAt = opening.time().isAfter(receivedAt) ? receivedAt : opening.time();
        current.sequence = ticket;
        if (inserted) {
            log.info("第三方开服通知已保存，服务器={}，事件时间={}，事件={}",
                    server.serverName(), Jx3Time.format(opening.time()), event.eventId());
            publisher.publishEvent(event);
        }
    }

    private ServerState stateFor(GameServer server) {
        return states.computeIfAbsent(server.endpoint(), ignored -> {
            ServerState state = new ServerState();
            String key = "server:" + server.zoneId() + ":" + server.serverName();
            var stored = repository.load(key);
            if (stored != null) {
                state.lastSavedStatus = stored.path("status").asText(null);
            }
            if (stored != null && stored.hasNonNull("lastOpeningAt")) {
                state.lastOpeningAt = Jx3Time.parse(stored.path("lastOpeningAt").asText());
            }
            if (stored != null) {
                // 旧存档只在初始化时查一次关服事件；显式 null 表示已知没有可靠时间。
                state.lastClosingAt = stored.has("lastClosingAt")
                        ? (stored.hasNonNull("lastClosingAt")
                                ? Jx3Time.parse(stored.path("lastClosingAt").asText()) : null)
                        : repository.latestServerClosingAt(key);
            }
            // 首次清单失败时的通知仍可去重；恢复映射后沿用同一开服时间水位。
            List<String> names = new ArrayList<>(server.aliases());
            names.add(server.serverName());
            for (String name : names) {
                var unresolved = repository.load("server-unresolved:" + server.zoneName() + ":" + name);
                if (unresolved != null && unresolved.hasNonNull("lastOpeningAt")) {
                    Instant openingAt = Jx3Time.parse(unresolved.path("lastOpeningAt").asText());
                    if (state.lastOpeningAt == null || openingAt.isAfter(state.lastOpeningAt)) {
                        state.lastOpeningAt = openingAt;
                        state.lastSavedStatus = "reachable";
                        state.tracker.confirm("reachable");
                    }
                }
            }
            return state;
        });
    }

    /** 无缓存映射时保留第三方区服身份，不伪造官方大区 ID。 */
    private synchronized void publishUnresolvedOpening(ServerOpening opening) {
        if (stopped) {
            throw new IllegalStateException("开服监听已停止");
        }
        String key = "server-unresolved:" + opening.zone() + ":" + opening.server();
        var previous = repository.load(key);
        var registered = repository.latestServerState(opening.zone(), opening.server());
        // 正式服记录包含后续关服状态；相同水位时优先使用它，避免旧兜底记录吞掉再次开服。
        if (registered != null && registered.hasNonNull("lastOpeningAt")
                && (previous == null || !Jx3Time.parse(registered.path("lastOpeningAt").asText())
                        .isBefore(Jx3Time.parse(previous.path("lastOpeningAt").asText())))) {
            previous = registered;
        }
        if (previous != null && isDuplicateOpening(opening,
                Jx3Time.parse(previous.path("lastOpeningAt").asText()), previous.path("status").asText(null))) {
            log.info("合并重复开服通知，大区={}，服务器={}，事件时间={}，已登记开服时间={}",
                    opening.zone(), opening.server(), Jx3Time.format(opening.time()),
                    previous.path("lastOpeningAt").asText());
            return;
        }
        var event = new Jx3Event("jx3.server.changed", UUID.randomUUID().toString(), Jx3Time.format(opening.time()),
                opening.message(), new ServerEventData(null, opening.zone(), opening.server(), List.of(),
                        null, "reachable", "jx3api", null));
        var state = mapper.createObjectNode().put("status", "reachable")
                .put("lastOpeningAt", Jx3Time.format(opening.time()));
        if (previous != null && previous.has("lastClosingAt")) {
            state.set("lastClosingAt", previous.get("lastClosingAt"));
        }
        if (repository.save(key, state, event)) {
            log.warn("第三方开服消息已保存，无法取得官方核验地址，大区={}，服务器={}，事件={}",
                    opening.zone(), opening.server(), event.eventId());
            publisher.publishEvent(event);
        }
    }

    private static boolean isDuplicateOpening(ServerOpening opening, Instant lastOpeningAt, String lastSavedStatus) {
        // 两路检测时间不一致，短时间内视为同次开服；明确关服后允许新开服，旧通知仍按水位丢弃。
        // 被合并的通知不推进水位，避免持续重复通知无限延长去重窗口。
        return lastOpeningAt != null && (!opening.time().isAfter(lastOpeningAt)
                || (!"unreachable".equals(lastSavedStatus)
                    && !opening.time().isAfter(lastOpeningAt.plus(OPENING_DEDUP_WINDOW))));
    }

    @PreDestroy
    public synchronized void close() {
        stopped = true;
        openingTasks.values().forEach(task -> task.cancel(false));
        openingTasks.clear();
    }

    /** 此状态只在监听服务锁内访问，网络请求不持有该锁。 */
    private static final class ServerState {
        private final ServerStateTracker tracker = new ServerStateTracker();
        private Instant lastOpeningAt;
        private Instant lastClosingAt;
        private Instant lastVerifiedAt;
        // 持久化状态仅用于跨重启去重，不恢复 TCP 基线，以免补报停机期间的变化。
        private String lastSavedStatus;
        private long sequence;
    }

    private record ProbeObservation(GameServer server, ServerProbeResult result, Instant observedAt, long ticket) {}

}
