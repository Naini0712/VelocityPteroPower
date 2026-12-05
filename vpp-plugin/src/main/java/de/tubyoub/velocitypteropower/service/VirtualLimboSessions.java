package de.tubyoub.velocitypteropower.service;

import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

/**
 * Thread-safe state registry for virtual waiting sessions.
 * No proxy calls are made while holding its monitor.
 */
public final class VirtualLimboSessions {
    public enum State { ENTERING, WAITING, TRANSFERRING }

    public record Ticket(UUID playerId, String target, UUID generation) {}
    public record Session(Ticket ticket, State state) {}

    private final Map<UUID, Session> sessions = new HashMap<>();

    public synchronized Optional<Ticket> reserve(UUID playerId, String target) {
        Objects.requireNonNull(playerId, "playerId");
        Objects.requireNonNull(target, "target");
        if (target.isBlank()) {
            throw new IllegalArgumentException("Blank target");
        }
        if (sessions.containsKey(playerId)) {
            return Optional.empty();
        }
        Ticket ticket = new Ticket(playerId, target, UUID.randomUUID());
        sessions.put(playerId, new Session(ticket, State.ENTERING));
        return Optional.of(ticket);
    }

    public synchronized Optional<Session> find(UUID playerId) {
        return Optional.ofNullable(sessions.get(playerId));
    }

    public synchronized boolean markWaiting(Ticket ticket) {
        return transition(ticket, State.ENTERING, State.WAITING);
    }

    public synchronized boolean beginTransfer(Ticket ticket) {
        return transition(ticket, State.WAITING, State.TRANSFERRING);
    }

    public synchronized boolean completeTransfer(Ticket ticket, String connectedTarget) {
        Session current = sessions.get(ticket.playerId());
        if (current == null || !current.ticket().equals(ticket)
                || current.state() != State.TRANSFERRING
                || !ticket.target().equalsIgnoreCase(connectedTarget)) {
            return false;
        }
        sessions.remove(ticket.playerId());
        return true;
    }

    /** Expire only the matching entry that has not reached WAITING. */
    public synchronized boolean expireEntry(Ticket ticket) {
        Session current = sessions.get(ticket.playerId());
        if (current == null || !current.ticket().equals(ticket)
                || current.state() != State.ENTERING) return false;
        sessions.remove(ticket.playerId());
        return true;
    }

    /** Atomically expire only the specified in-flight transfer. */
    public synchronized boolean expireTransfer(Ticket ticket) {
        Session current = sessions.get(ticket.playerId());
        if (current == null || !current.ticket().equals(ticket)
                || current.state() != State.TRANSFERRING) return false;
        sessions.remove(ticket.playerId());
        return true;
    }

    public synchronized boolean cancel(Ticket ticket) {
        Session current = sessions.get(ticket.playerId());
        if (current == null || !current.ticket().equals(ticket)) {
            return false;
        }
        sessions.remove(ticket.playerId());
        return true;
    }

    public synchronized Map<UUID, Session> snapshot() {
        return Map.copyOf(sessions);
    }

    /** Atomically detach all sessions for caller-managed shutdown cleanup. */
    public synchronized Map<UUID, Session> drain() {
        Map<UUID, Session> detached = Map.copyOf(sessions);
        sessions.clear();
        return detached;
    }

    private boolean transition(Ticket ticket, State expected, State next) {
        Session current = sessions.get(ticket.playerId());
        if (current == null || !current.ticket().equals(ticket) || current.state() != expected) {
            return false;
        }
        sessions.put(ticket.playerId(), new Session(ticket, next));
        return true;
    }
}
