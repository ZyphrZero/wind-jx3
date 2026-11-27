package com.hidewnd.winds.jx3.client;

import com.hidewnd.winds.jx3.model.GameServer;
import com.hidewnd.winds.jx3.model.ProbeStatus;
import com.hidewnd.winds.jx3.model.ServerProbeResult;

import java.io.IOException;
import java.net.ConnectException;
import java.net.InetSocketAddress;
import java.net.Proxy;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.time.Duration;
import java.util.Locale;
import java.util.Objects;
import java.util.concurrent.TimeUnit;

/** 探测网关和公网参照地址的直连 TCP 连通性；连接超时单独计数，路由等错误仍视为未知。 */
public class TcpServerProbe {
    private final int timeoutMillis;

    public TcpServerProbe(Duration timeout) {
        timeoutMillis = Math.toIntExact(timeout.toMillis());
        if (timeoutMillis <= 0) {
            throw new IllegalArgumentException("区服连接超时必须为正数");
        }
    }

    public ServerProbeResult check(GameServer server) {
        return check(server.host(), server.port());
    }

    public boolean canReachInternet() {
        // 两个独立公网服务使用固定 IP，避免本地 DNS 故障干扰与游戏网关的直连对照。
        return check("223.5.5.5", 443).status() == ProbeStatus.REACHABLE
                || check("1.12.12.12", 443).status() == ProbeStatus.REACHABLE;
    }

    private ServerProbeResult check(String host, int port) {
        long started = System.nanoTime();
        // 网关探测必须直连，避免 JVM SOCKS/ProxySelector 让探测与 nc 使用不同路径。
        try (Socket socket = new Socket(Proxy.NO_PROXY)) {
            socket.connect(new InetSocketAddress(host, port), timeoutMillis);
            return new ServerProbeResult(
                    ProbeStatus.REACHABLE,
                    null,
                    null,
                    TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started));
        } catch (IOException exception) {
            String detail = Objects.toString(exception.getMessage(), "");
            String message = detail.toLowerCase(Locale.ROOT);
            // ConnectException 也可能包含网络不可达，不能一概作为连接被拒绝。
            boolean refused =
                    exception instanceof ConnectException
                            && (message.contains("refused") || message.contains("拒绝"));
            ProbeStatus status = refused ? ProbeStatus.REFUSED : ProbeStatus.UNKNOWN;
            if (exception instanceof SocketTimeoutException) {
                status = ProbeStatus.TIMEOUT;
            }
            return new ServerProbeResult(
                    status,
                    exception.getClass().getSimpleName(),
                    detail,
                    TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started));
        }
    }
}
