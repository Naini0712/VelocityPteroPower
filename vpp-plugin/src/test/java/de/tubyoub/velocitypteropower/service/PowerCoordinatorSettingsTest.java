package de.tubyoub.velocitypteropower.service;

import org.junit.jupiter.api.Test;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

class PowerCoordinatorSettingsTest {
    private static final String URL = "http://127.0.0.1:12345";
    private static final String SECRET = "a".repeat(32);
    private final UUID id = UUID.randomUUID();

    @Test void disabledSettingsHaveNoClientOrMapping() {
        var settings = PowerCoordinatorSettings.disabled();
        assertFalse(settings.isEnabled());
        assertTrue(settings.serverUuid("survival").isEmpty());
        assertThrows(IllegalStateException.class, settings::client);
    }

    @Test void enabledSettingsResolveAliasesCaseInsensitively() {
        var settings = PowerCoordinatorSettings.enabled(URL, SECRET,
                Map.of("Survival", id.toString()));
        assertTrue(settings.isEnabled());
        assertNotNull(settings.client());
        assertEquals(id, settings.serverUuid("SURVIVAL").orElseThrow());
        assertTrue(settings.serverUuid("unknown").isEmpty());
    }

    @Test void mappingIsCopied() {
        var mapping = new HashMap<String, String>();
        mapping.put("survival", id.toString());
        var settings = PowerCoordinatorSettings.enabled(URL, SECRET, mapping);
        mapping.clear();
        assertEquals(id, settings.serverUuid("survival").orElseThrow());
    }

    @Test void emptyMappingIsRejected() {
        assertThrows(IllegalArgumentException.class,
                () -> PowerCoordinatorSettings.enabled(URL, SECRET, Map.of()));
        assertThrows(IllegalArgumentException.class,
                () -> PowerCoordinatorSettings.enabled(URL, SECRET, null));
    }

    @Test void incompleteUuidIsRejected() {
        for (String invalid : new String[]{"abcd1234", "1-1-1-1-1", "not-a-uuid"}) {
            assertThrows(IllegalArgumentException.class,
                    () -> PowerCoordinatorSettings.enabled(URL, SECRET, Map.of("survival", invalid)));
        }
    }

    @Test void duplicateUuidIsRejected() {
        assertThrows(IllegalArgumentException.class,
                () -> PowerCoordinatorSettings.enabled(URL, SECRET,
                        Map.of("survival", id.toString(), "creative", id.toString())));
    }

    @Test void duplicateNormalizedAliasIsRejected() {
        assertThrows(IllegalArgumentException.class,
                () -> PowerCoordinatorSettings.enabled(URL, SECRET,
                        Map.of("Survival", id.toString(), "survival", UUID.randomUUID().toString())));
    }

    @Test void invalidAliasesAreRejected() {
        for (String alias : new String[]{"", " ", " survival", "survival "}) {
            assertThrows(IllegalArgumentException.class,
                    () -> PowerCoordinatorSettings.enabled(URL, SECRET, Map.of(alias, id.toString())));
        }
    }

    @Test void invalidTransportSettingsAreRejected() {
        var mapping = Map.of("survival", id.toString());
        assertThrows(IllegalArgumentException.class,
                () -> PowerCoordinatorSettings.enabled("ftp://localhost", SECRET, mapping));
        assertThrows(IllegalArgumentException.class,
                () -> PowerCoordinatorSettings.enabled(URL, "short", mapping));
    }
}
