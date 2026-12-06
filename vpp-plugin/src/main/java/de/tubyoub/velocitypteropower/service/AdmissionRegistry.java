package de.tubyoub.velocitypteropower.service;

import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.Executor;

/** Tracks outstanding attempts, including ambiguous remote reservations. */
public final class AdmissionRegistry {
    private final Map<UUID, Entry> entries = new HashMap<>();

    public record Entry(Object owner, UUID server, AdmissionReservation reservation) {}

    public synchronized Optional<Entry> begin(UUID player, Object owner, UUID server,
                                               PowerCoordinatorClient client, Executor worker) {
        Objects.requireNonNull(player);
        Objects.requireNonNull(owner);
        Objects.requireNonNull(server);
        if (entries.containsKey(player)) {
            return Optional.empty();
        }
        Entry entry = new Entry(owner, server, new AdmissionReservation(client, worker, server));
        entries.put(player, entry);
        return Optional.of(entry);
    }

    public synchronized Optional<Entry> find(UUID player, Object owner) {
        Entry entry = entries.get(player);
        return entry != null && entry.owner() == owner ? Optional.of(entry) : Optional.empty();
    }

    public boolean forgetTerminal(UUID player, Entry expected) {
        if (expected == null) return false;
        // Terminal states cannot become active again. Read before taking the registry
        // monitor, since reservation completion callbacks may already hold its monitor.
        var state = expected.reservation().state();
        if (state != AdmissionReservation.State.RELEASED
                && state != AdmissionReservation.State.DENIED) {
            return false;
        }
        synchronized (this) {
            if (entries.get(player) != expected) return false;
            entries.remove(player);
            return true;
        }
    }

    public synchronized int outstandingCount() {
        return entries.size();
    }
}
