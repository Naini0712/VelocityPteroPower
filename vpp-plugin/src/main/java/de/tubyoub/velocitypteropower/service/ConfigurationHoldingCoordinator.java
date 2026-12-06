package de.tubyoub.velocitypteropower.service;

import com.velocitypowered.api.event.Continuation;
import com.velocitypowered.api.event.EventTask;
import com.velocitypowered.api.event.player.ServerPreConnectEvent;
import com.velocitypowered.api.network.ProtocolState;
import com.velocitypowered.api.proxy.Player;
import com.velocitypowered.api.proxy.ProxyServer;
import net.kyori.adventure.text.Component;
import org.slf4j.Logger;

import java.util.HashMap;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.Executor;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.BiConsumer;

/** Holds the original initial connection event, without entering PLAY or issuing
 * a second connection request. Serializes terminal transitions and queue hooks. */
public final class ConfigurationHoldingCoordinator {
    public enum Outcome { READY, DISCONNECTED, CANCELLED }
    private final ProxyServer proxy;
    private final ConfigurationHoldingGateway gateway;
    private final Logger logger;
    private final Executor terminalExecutor;
    private final Map<UUID, Session> sessions = new HashMap<>();
    private boolean closed;

    public static final class Session {
        private final Player player;
        private final ServerPreConnectEvent event;
        private final Continuation continuation;
        private final String target;
        private final BiConsumer<Session, Outcome> completion;
        private ScheduledFuture<?> keepAlive;
        private ScheduledFuture<?> deadline;
        private boolean finished;
        private boolean cancellationQueued;
        private final long startedNanos = System.nanoTime();
        private int keepAlivesSent;
        private Session(ServerPreConnectEvent event, Continuation continuation,
                        BiConsumer<Session, Outcome> completion) {
            this.event = event;
            this.player = event.getPlayer();
            this.target = event.getOriginalServer().getServerInfo().getName();
            this.continuation = continuation;
            this.completion = completion;
        }
        public Player player() { return player; }
        public String target() { return target; }
    }

    public ConfigurationHoldingCoordinator(ProxyServer proxy, ConfigurationHoldingGateway gateway, Logger logger) {
        this(proxy, gateway, logger, Runnable::run);
    }

    public ConfigurationHoldingCoordinator(ProxyServer proxy, ConfigurationHoldingGateway gateway,
                                           Logger logger, Executor terminalExecutor) {
        this.proxy = proxy;
        this.gateway = gateway;
        this.logger = logger;
        this.terminalExecutor = terminalExecutor;
    }

    /** Validate the optional runtime bridge before claiming a cold start. */
    public boolean available(Player player) {
        try {
            return !gateway.open(player).eventLoop().isShutdown();
        } catch (RuntimeException | LinkageError failure) {
            logger.warn("Configuration holding unavailable: {}", failure.toString());
            return false;
        }
    }

    private boolean eligible(Session s) {
        return s.player.isActive()
                && proxy.getPlayer(s.player.getUniqueId()).orElse(null) == s.player
                && s.player.getProtocolState() == ProtocolState.CONFIGURATION
                && s.player.getCurrentServer().isEmpty()
                && s.event.getPreviousServer() == null
                && proxy.getServer(s.target).filter(s.event.getOriginalServer()::equals).isPresent()
                && s.event.getResult().isAllowed()
                && s.event.getResult().getServer().filter(s.event.getOriginalServer()::equals).isPresent();
    }

    /** The enqueue hook runs only after the exact session is registered. */
    public EventTask hold(ServerPreConnectEvent event, long timeoutSeconds,
                          Runnable enqueue, BiConsumer<Session, Outcome> completion) {
        return EventTask.withContinuation(c -> begin(new Session(event, c, completion), timeoutSeconds, enqueue));
    }

    private synchronized void begin(Session s, long timeoutSeconds, Runnable enqueue) {
        if (closed || !eligible(s) || sessions.containsKey(s.player.getUniqueId())) {
            denyUnregistered(s);
            return;
        }
        sessions.put(s.player.getUniqueId(), s);
        try {
            var transport = gateway.open(s.player);
            s.keepAlive = transport.eventLoop().scheduleAtFixedRate(
                    () -> tick(s, transport.keepAlive()), 5, 5, TimeUnit.SECONDS);
            // Failsafe for a lost watcher or stalled queue; the shared watcher normally decides first.
            s.deadline = transport.eventLoop().schedule(
                    () -> requestCancel(s, Component.text("Timed out waiting for the requested server.")),
                    Math.max(1L, timeoutSeconds), TimeUnit.SECONDS);
            enqueue.run();
            logger.info("Configuration holding started for {} -> {}.", s.player.getUsername(), s.target);
        } catch (RuntimeException | LinkageError failure) {
            logger.warn("Configuration holding start failed for {}: {}", s.player.getUsername(), failure.toString());
            finish(s, Outcome.CANCELLED, Component.text("Server waiting is unavailable. Please reconnect."));
        }
    }

    private void denyUnregistered(Session s) {
        try {
            s.event.setResult(ServerPreConnectEvent.ServerResult.denied());
            // Do not disconnect the owner of an existing hold due to a duplicate event.
            if (!sessions.containsKey(s.player.getUniqueId()) && s.player.isActive()) {
                s.player.disconnect(Component.text("Server waiting is unavailable. Please reconnect."));
            }
        } finally {
            s.continuation.resume();
        }
    }

    private synchronized void tick(Session s, Runnable send) {
        if (!owns(s) || s.cancellationQueued) return;
        if (!eligible(s)) {
            requestCancel(s, Component.text("Server waiting ended. Please reconnect."));
            return;
        }
        try {
            send.run();
            s.keepAlivesSent++;
        } catch (RuntimeException | LinkageError failure) {
            logger.warn("Configuration holding KeepAlive failed: {}", failure.toString());
            requestCancel(s, Component.text("Server waiting is unavailable. Please reconnect."));
        }
    }

    /** Do not perform queue persistence or other terminal hooks on the Netty loop. */
    private synchronized void requestCancel(Session s, Component reason) {
        if (!owns(s) || s.cancellationQueued) return;
        s.cancellationQueued = true;
        if (s.keepAlive != null) {
            s.keepAlive.cancel(false);
            s.keepAlive = null;
        }
        try {
            terminalExecutor.execute(() -> cancel(s, reason));
        } catch (RuntimeException failure) {
            // If the scheduler is shutting down, still release the event.
            cancel(s, reason);
        }
    }

    private boolean owns(Session s) {
        return !s.finished && sessions.get(s.player.getUniqueId()) == s;
    }

    public synchronized Session find(Player player) {
        Session s = sessions.get(player.getUniqueId());
        return s != null && s.player == player && !s.finished ? s : null;
    }

    public synchronized boolean isWaiting(Player player, String target) {
        Session s = find(player);
        return s != null && s.target.equalsIgnoreCase(target);
    }

    /** Call only after the startup watcher has revalidated the target and access. */
    public synchronized boolean ready(Session s) {
        if (!owns(s)) return false;
        boolean allow = !s.cancellationQueued && eligible(s);
        return finish(s, allow ? Outcome.READY : Outcome.CANCELLED,
                allow ? null : Component.text("Server waiting ended. Please reconnect.")) == Outcome.READY;
    }

    public synchronized void cancel(Session s, Component reason) {
        if (owns(s)) finish(s, Outcome.CANCELLED, reason);
    }

    public synchronized boolean disconnect(Player player) {
        Session s = find(player);
        if (s == null) return false;
        finish(s, Outcome.DISCONNECTED, null);
        return true;
    }

    private Outcome finish(Session s, Outcome outcome, Component reason) {
        if (!owns(s)) return null;
        s.finished = true;
        if (s.keepAlive != null) s.keepAlive.cancel(false);
        if (s.deadline != null) s.deadline.cancel(false);
        try {
            // Clean the exact queue while this session still owns its UUID.
            s.completion.accept(s, outcome);
        } catch (RuntimeException failure) {
            logger.warn("Configuration holding cleanup failed: {}", failure.toString());
            outcome = Outcome.CANCELLED;
            reason = Component.text("Server waiting ended. Please reconnect.");
        } finally {
            sessions.remove(s.player.getUniqueId(), s);
            try {
                if (outcome != Outcome.READY) {
                    s.event.setResult(ServerPreConnectEvent.ServerResult.denied());
                    if (reason != null && s.player.isActive()) s.player.disconnect(reason);
                }
                logger.info("Configuration holding {} for {} -> {} (elapsed={}ms, keepAlives={}, active={}).",
                        outcome, s.player.getUsername(), s.target,
                        TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - s.startedNanos),
                        s.keepAlivesSent, sessions.size());
            } finally {
                s.continuation.resume();
            }
        }
        return outcome;
    }

    public synchronized void shutdown() {
        closed = true;
        for (Session s : java.util.List.copyOf(sessions.values())) {
            cancel(s, Component.text("Proxy shutting down."));
        }
    }
}
