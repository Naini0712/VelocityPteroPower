package de.tubyoub.velocitypteropower.service;

import com.velocitypowered.api.proxy.Player;
import com.velocitypowered.api.proxy.server.RegisteredServer;
import java.util.Objects;
import java.lang.ref.WeakReference;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Consumer;

/** Coordinates admitted players; backend connection events confirm transfers. */
public final class VirtualLimboCoordinator {
    private final VirtualLimboGateway gateway;
    private final VirtualLimboSessions sessions = new VirtualLimboSessions();
    private final ConcurrentHashMap<VirtualLimboSessions.Ticket, VirtualLimboGateway.Session> handles =
            new ConcurrentHashMap<>();

    public VirtualLimboCoordinator(VirtualLimboGateway gateway) {
        this.gateway = Objects.requireNonNull(gateway);
    }

    private final ConcurrentHashMap<VirtualLimboSessions.Ticket, Player> owners =
            new ConcurrentHashMap<>();

    private final java.util.Set<UUID> closingPlayers = new java.util.HashSet<>();
    private boolean closed;
    private int providerCallsInFlight;
    private boolean shutdownCleanupComplete;
    private boolean disposalClaimed;
    // Weak identity tracking avoids retaining handles from completed sessions.
    private final List<WeakReference<VirtualLimboGateway.Session>> closedHandles = new ArrayList<>();

    private void closeOnce(VirtualLimboGateway.Session handle) {
        synchronized (closedHandles) {
            closedHandles.removeIf(ref -> ref.get() == null);
            for (var ref : closedHandles) {
                if (ref.get() == handle) return;
            }
            closedHandles.add(new WeakReference<>(handle));
        }
        handle.close();
    }

    public boolean enter(Player player, String target, Consumer<Throwable> failure) {
        VirtualLimboSessions.Ticket ticket;
        synchronized (this) {
            if (closed || closingPlayers.contains(player.getUniqueId())) return false;
            var reserved = sessions.reserve(player.getUniqueId(), target);
            if (reserved.isEmpty()) return false;
            ticket = reserved.get();
            owners.put(ticket, player);
            providerCallsInFlight++;
        }
        try {
        try {
            gateway.enter(player, new VirtualLimboGateway.EntryListener() {
                @Override public void onReady(VirtualLimboGateway.Session handle) {
                    synchronized (VirtualLimboCoordinator.this) {
                        if (!closed && sessions.markWaiting(ticket)) {
                            handles.put(ticket, handle);
                            return;
                        }
                        // A duplicate notification for the registered handle is not
                        // a new resource and must not close the active session.
                        if (handles.get(ticket) == handle) return;
                        // Closing a provider handle may disconnect the entire Player.
                        // Never close a stale handle against a replacement on that same connection.
                        if (find(player).isPresent()) return;
                        if (!closingPlayers.add(ticket.playerId())) return;
                        providerCallsInFlight++;
                    }
                    try {
                        closeOnce(handle);
                    } finally {
                        synchronized (VirtualLimboCoordinator.this) {
                            closingPlayers.remove(ticket.playerId());
                        }
                        finishProviderCall();
                    }
                }

                @Override public void onExit() {
                    synchronized (VirtualLimboCoordinator.this) {
                        handles.remove(ticket);
                        // Normal transfer exits limbo before backend confirmation.
                        sessions.find(ticket.playerId()).filter(s -> s.ticket().equals(ticket))
                                .filter(s -> s.state() != VirtualLimboSessions.State.TRANSFERRING)
                                .ifPresent(s -> { if (sessions.cancel(ticket)) owners.remove(ticket); });
                    }
                }

                @Override public void onFailure(Throwable cause) {
                    synchronized (VirtualLimboCoordinator.this) {
                        handles.remove(ticket);
                        if (!sessions.cancel(ticket)) return;
                        owners.remove(ticket);
                    }
                    failure.accept(cause);
                }
            });
        } catch (RuntimeException cause) {
            boolean cancelled;
            synchronized (this) {
                handles.remove(ticket);
                cancelled = sessions.cancel(ticket);
                if (cancelled) owners.remove(ticket);
            }
            if (cancelled) failure.accept(cause);
        }
        } finally {
            finishProviderCall();
        }
        return true;
    }

    // Called only under the coordinator monitor.
    private boolean claimDisposal() {
        if (!closed || !shutdownCleanupComplete || providerCallsInFlight != 0 || disposalClaimed) return false;
        disposalClaimed = true;
        return true;
    }

    private void finishProviderCall() {
        boolean dispose;
        synchronized (this) {
            providerCallsInFlight--;
            dispose = claimDisposal();
        }
        if (dispose) gateway.dispose();
    }

    public boolean isWaitingFor(UUID playerId, String target) {
        return sessions.find(playerId)
                .map(s -> s.ticket().target().equalsIgnoreCase(target)).orElse(false);
    }

    public boolean transfer(UUID playerId, RegisteredServer target) {
        return transferSession(sessions.find(playerId).orElse(null), target);
    }

    public boolean transfer(Player player, RegisteredServer target) {
        return transferSession(find(player).orElse(null), target);
    }

    private boolean transferSession(VirtualLimboSessions.Session current, RegisteredServer target) {
        if (current == null || !current.ticket().target().equalsIgnoreCase(target.getServerInfo().getName())) {
            return false;
        }
        var ticket = current.ticket();
        VirtualLimboGateway.Session handle;
        synchronized (this) {
            if (closed) return false;
            handle = handles.get(ticket);
            if (handle == null || !sessions.beginTransfer(ticket)) return false;
            providerCallsInFlight++;
        }
        try {
            handle.transfer(target);
            return true;
        } catch (RuntimeException failure) {
            synchronized (this) {
                handles.remove(ticket);
                sessions.cancel(ticket);
                owners.remove(ticket);
            }
            throw failure;
        } finally {
            finishProviderCall();
        }
    }

    public synchronized boolean confirm(VirtualLimboSessions.Ticket ticket, String target) {
        if (!sessions.completeTransfer(ticket, target)) return false;
        handles.remove(ticket);
        owners.remove(ticket);
        return true;
    }

    public java.util.Optional<VirtualLimboSessions.Session> find(Player player) {
        return sessions.find(player.getUniqueId())
                .filter(session -> owners.get(session.ticket()) == player);
    }

    public java.util.Optional<VirtualLimboSessions.Session> find(UUID playerId) {
        return sessions.find(playerId);
    }

    public boolean expireEntry(VirtualLimboSessions.Ticket ticket) {
        VirtualLimboGateway.Session handle;
        synchronized (this) {
            if (!sessions.expireEntry(ticket)) return false;
            owners.remove(ticket);
            handle = handles.remove(ticket);
            if (handle != null) {
                closingPlayers.add(ticket.playerId());
                providerCallsInFlight++;
            }
        }
        if (handle != null) {
            try {
                closeOnce(handle);
            } finally {
                synchronized (this) {
                    closingPlayers.remove(ticket.playerId());
                }
                finishProviderCall();
            }
        }
        return true;
    }

    public synchronized boolean expireTransfer(VirtualLimboSessions.Ticket ticket) {
        if (!sessions.expireTransfer(ticket)) return false;
        handles.remove(ticket);
        owners.remove(ticket);
        return true;
    }

    public void shutdown() {
        java.util.Map<UUID, VirtualLimboSessions.Session> detached;
        synchronized (this) {
            if (closed) return;
            closed = true;
            detached = sessions.drain();
        }
        RuntimeException first = null;
        for (var session : detached.values()) {
            owners.remove(session.ticket());
            var handle = handles.remove(session.ticket());
            if (handle != null) {
                try { closeOnce(handle); }
                catch (RuntimeException failure) {
                    if (first == null) first = failure;
                }
            }
        }
        boolean dispose;
        synchronized (this) {
            shutdownCleanupComplete = true;
            dispose = claimDisposal();
        }
        if (dispose) {
            try { gateway.dispose(); }
            catch (RuntimeException failure) {
                if (first == null) first = failure;
            }
        }
        if (first != null) throw first;
    }

    public boolean cancel(VirtualLimboSessions.Ticket ticket) {
        VirtualLimboGateway.Session handle;
        synchronized (this) {
            if (!sessions.cancel(ticket)) return false;
            owners.remove(ticket);
            handle = handles.remove(ticket);
            if (handle != null) {
                closingPlayers.add(ticket.playerId());
                providerCallsInFlight++;
            }
        }
        if (handle != null) {
            try {
                closeOnce(handle);
            } finally {
                synchronized (this) {
                    closingPlayers.remove(ticket.playerId());
                }
                finishProviderCall();
            }
        }
        return true;
    }
}
