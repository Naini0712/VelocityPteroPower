package de.tubyoub.velocitypteropower.service;

import java.net.URI;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

/** Explicit mapping; never derive a full UUID from a short panel identifier. */
public final class PowerCoordinatorSettings {
    public enum Mode { DISABLED, INVALID, ENABLED }

    private final Mode mode;
    private final PowerCoordinatorClient client;
    private final Map<String, UUID> servers;

    private PowerCoordinatorSettings(Mode mode, PowerCoordinatorClient client, Map<String, UUID> servers) {
        this.mode = mode;
        this.client = client;
        this.servers = Map.copyOf(servers);
    }

    public static PowerCoordinatorSettings disabled() {
        return new PowerCoordinatorSettings(Mode.DISABLED, null, Map.of());
    }

    public static PowerCoordinatorSettings invalid() {
        return new PowerCoordinatorSettings(Mode.INVALID, null, Map.of());
    }

    public Mode mode() {
        return mode;
    }

    public static PowerCoordinatorSettings enabled(String url, String secret,
                                                    Map<String, String> mapping) {
        if (mapping == null || mapping.isEmpty()) {
            throw new IllegalArgumentException("Coordinator server mapping is required");
        }
        Map<String, UUID> validated = new HashMap<>();
        var ids = new HashSet<UUID>();
        for (var entry : mapping.entrySet()) {
            String alias = normalize(entry.getKey());
            String value = entry.getValue();
            if (value == null || !value.matches(
                    "[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}")) {
                throw new IllegalArgumentException("Full coordinator server UUID required");
            }
            UUID id = UUID.fromString(value);
            if (validated.putIfAbsent(alias, id) != null || !ids.add(id)) {
                throw new IllegalArgumentException("Duplicate coordinator server mapping");
            }
        }
        return new PowerCoordinatorSettings(Mode.ENABLED, new PowerCoordinatorClient(URI.create(url), secret), validated);
    }

    private static String normalize(String alias) {
        if (alias == null || alias.isBlank() || !alias.equals(alias.trim())) {
            throw new IllegalArgumentException("Invalid coordinator server alias");
        }
        return alias.toLowerCase(Locale.ROOT);
    }

    public boolean isEnabled() {
        return mode == Mode.ENABLED;
    }

    public Optional<UUID> serverUuid(String alias) {
        return Optional.ofNullable(servers.get(normalize(alias)));
    }

    public PowerCoordinatorClient client() {
        if (!isEnabled()) {
            throw new IllegalStateException("Coordinator is not available");
        }
        return client;
    }
}
