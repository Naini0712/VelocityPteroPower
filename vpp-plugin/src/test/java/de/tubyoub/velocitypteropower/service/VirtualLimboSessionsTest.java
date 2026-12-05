package de.tubyoub.velocitypteropower.service;

import org.junit.jupiter.api.Test;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import static org.junit.jupiter.api.Assertions.*;

class VirtualLimboSessionsTest {
    private final VirtualLimboSessions sessions = new VirtualLimboSessions();
    private final UUID player = UUID.randomUUID();

    @Test void normalLifecycle() {
        var ticket = sessions.reserve(player, "sv02").orElseThrow();
        assertEquals(VirtualLimboSessions.State.ENTERING, sessions.find(player).orElseThrow().state());
        assertTrue(sessions.markWaiting(ticket));
        assertEquals(VirtualLimboSessions.State.WAITING, sessions.find(player).orElseThrow().state());
        assertTrue(sessions.beginTransfer(ticket));
        assertEquals(VirtualLimboSessions.State.TRANSFERRING, sessions.find(player).orElseThrow().state());
        assertTrue(sessions.completeTransfer(ticket, "sv02"));
        assertTrue(sessions.find(player).isEmpty());
    }

    @Test void duplicateReservationRejected() {
        sessions.reserve(player, "sv02").orElseThrow();
        assertTrue(sessions.reserve(player, "sv03").isEmpty());
    }

    @Test void invalidTransitionsRejected() {
        var ticket = sessions.reserve(player, "sv02").orElseThrow();
        assertFalse(sessions.beginTransfer(ticket));
        assertFalse(sessions.completeTransfer(ticket, "sv02"));
        assertTrue(sessions.markWaiting(ticket));
        assertFalse(sessions.markWaiting(ticket));
        assertTrue(sessions.beginTransfer(ticket));
        assertFalse(sessions.beginTransfer(ticket));
    }

    @Test void wrongBackendDoesNotCompleteTransfer() {
        var ticket = sessions.reserve(player, "sv02").orElseThrow();
        sessions.markWaiting(ticket);
        sessions.beginTransfer(ticket);
        assertFalse(sessions.completeTransfer(ticket, "sv03"));
        assertTrue(sessions.completeTransfer(ticket, "SV02"));
    }

    @Test void staleCallbacksCannotModifyNewSession() {
        var old = sessions.reserve(player, "sv02").orElseThrow();
        assertTrue(sessions.cancel(old));
        var next = sessions.reserve(player, "sv02").orElseThrow();
        assertNotEquals(old.generation(), next.generation());
        assertFalse(sessions.markWaiting(old));
        assertFalse(sessions.cancel(old));
        assertTrue(sessions.markWaiting(next));
        assertTrue(sessions.beginTransfer(next));
        assertFalse(sessions.completeTransfer(old, "sv02"));
        assertTrue(sessions.completeTransfer(next, "sv02"));
    }

    @Test void cancellationWorksAtEveryStage() {
        var entering = sessions.reserve(player, "sv02").orElseThrow();
        assertTrue(sessions.cancel(entering));
        var waiting = sessions.reserve(player, "sv02").orElseThrow();
        sessions.markWaiting(waiting);
        assertTrue(sessions.cancel(waiting));
        var transferring = sessions.reserve(player, "sv02").orElseThrow();
        sessions.markWaiting(transferring);
        sessions.beginTransfer(transferring);
        assertTrue(sessions.cancel(transferring));
        assertFalse(sessions.cancel(transferring));
        assertTrue(sessions.snapshot().isEmpty());
    }

    @Test void independentPlayersAndShutdownDrain() {
        var a = sessions.reserve(player, "sv02").orElseThrow();
        var b = sessions.reserve(UUID.randomUUID(), "sv03").orElseThrow();
        var snapshot = sessions.snapshot();
        assertThrows(UnsupportedOperationException.class, snapshot::clear);
        assertEquals(2, sessions.drain().size());
        assertTrue(sessions.snapshot().isEmpty());
        assertFalse(sessions.cancel(a));
        assertFalse(sessions.markWaiting(b));
        assertEquals(2, snapshot.size());
    }

    @Test void concurrentReservationHasSingleWinner() throws Exception {
        var ready = new CountDownLatch(2);
        var start = new CountDownLatch(1);
        try (var executor = Executors.newFixedThreadPool(2)) {
            java.util.concurrent.Callable<Boolean> attempt = () -> {
                ready.countDown();
                if (!start.await(5, TimeUnit.SECONDS)) throw new AssertionError("start timeout");
                return sessions.reserve(player, "sv02").isPresent();
            };
            var a = executor.submit(attempt);
            var b = executor.submit(attempt);
            try {
                assertTrue(ready.await(5, TimeUnit.SECONDS));
            } finally {
                start.countDown();
            }
            assertNotEquals(a.get(5, TimeUnit.SECONDS), b.get(5, TimeUnit.SECONDS));
        }
    }

    @Test void invalidReservationRejected() {
        assertThrows(NullPointerException.class, () -> sessions.reserve(null, "sv02"));
        assertThrows(NullPointerException.class, () -> sessions.reserve(player, null));
        assertThrows(IllegalArgumentException.class, () -> sessions.reserve(player, " "));
        assertTrue(sessions.snapshot().isEmpty());
    }
}
