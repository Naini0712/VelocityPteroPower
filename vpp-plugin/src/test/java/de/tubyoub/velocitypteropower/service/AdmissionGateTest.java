package de.tubyoub.velocitypteropower.service;

import org.junit.jupiter.api.Test;
import java.io.IOException;
import java.util.ArrayDeque;
import java.util.Optional;
import java.util.UUID;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;
import static de.tubyoub.velocitypteropower.service.AdmissionGate.Decision.*;

class AdmissionGateTest {
    private final AdmissionRegistry registry = new AdmissionRegistry();
    private final ArrayDeque<Runnable> tasks = new ArrayDeque<>();
    private final AdmissionGate gate = new AdmissionGate(registry, tasks::add);
    private final UUID player = UUID.randomUUID();
    private final UUID server = UUID.randomUUID();
    private final Object owner = new Object();
    private final PowerCoordinatorClient client = mock(PowerCoordinatorClient.class);

    private PowerCoordinatorSettings enabled() {
        var settings = mock(PowerCoordinatorSettings.class);
        when(settings.mode()).thenReturn(PowerCoordinatorSettings.Mode.ENABLED);
        when(settings.serverUuid("survival")).thenReturn(Optional.of(server));
        when(settings.serverUuid("unknown")).thenReturn(Optional.empty());
        when(settings.serverUuid(" ")).thenThrow(new IllegalArgumentException());
        when(settings.client()).thenReturn(client);
        return settings;
    }

    @Test void disabledUsesLegacyWithoutReservation() {
        assertEquals(LEGACY, gate.acquire(PowerCoordinatorSettings.disabled(), player, owner, "survival").join().decision());
        assertEquals(0, registry.outstandingCount());
        assertTrue(tasks.isEmpty());
        verifyNoInteractions(client);
    }

    @Test void invalidConfigurationFailsClosed() {
        assertEquals(INVALID_CONFIGURATION, gate.acquire(PowerCoordinatorSettings.invalid(), player, owner, "survival").join().decision());
        assertEquals(0, registry.outstandingCount());
        assertTrue(tasks.isEmpty());
        verifyNoInteractions(client);
    }

    @Test void unknownAndInvalidAliasesFailClosed() {
        var settings = enabled();
        for (String alias : new String[]{"unknown", " "}) {
            assertEquals(UNKNOWN_SERVER, gate.acquire(settings, player, owner, alias).join().decision());
        }
        assertEquals(0, registry.outstandingCount());
        assertTrue(tasks.isEmpty());
        verifyNoInteractions(client);
    }

    @Test void successfulAcquireReturnsExactHeldEntryAsynchronously() throws Exception {
        when(client.acquireAdmission(eq(server), any(UUID.class))).thenReturn(Optional.of("a".repeat(32)));
        var future = gate.acquire(enabled(), player, owner, "survival");
        assertFalse(future.isDone());
        verifyNoInteractions(client);
        var entry = registry.find(player, owner).orElseThrow();
        tasks.remove().run();
        assertEquals(RESERVED, future.join().decision());
        assertSame(entry, future.join().entry());
        assertEquals(AdmissionReservation.State.HELD, entry.reservation().state());
        verify(client).acquireAdmission(server, entry.reservation().requestId());
    }

    @Test void duplicateAttemptDoesNotReplaceOutstandingEntry() {
        var settings = enabled();
        var first = gate.acquire(settings, player, owner, "survival");
        assertEquals(OUTSTANDING_ATTEMPT, gate.acquire(settings, player, new Object(), "survival").join().decision());
        assertFalse(first.isDone());
        assertEquals(1, tasks.size());
        assertEquals(1, registry.outstandingCount());
    }

    @Test void deniedAcquireRemovesTerminalEntry() throws Exception {
        when(client.acquireAdmission(eq(server), any(UUID.class))).thenReturn(Optional.empty());
        var future = gate.acquire(enabled(), player, owner, "survival");
        tasks.remove().run();
        assertEquals(DENIED, future.join().decision());
        assertNull(future.join().entry());
        assertEquals(0, registry.outstandingCount());
    }

    @Test void transportFailureRetainsUncertainEntry() throws Exception {
        when(client.acquireAdmission(eq(server), any(UUID.class))).thenThrow(new IOException());
        var settings = enabled();
        var future = gate.acquire(settings, player, owner, "survival");
        tasks.remove().run();
        assertEquals(UNCERTAIN, future.join().decision());
        assertSame(registry.find(player, owner).orElseThrow(), future.join().entry());
        assertEquals(OUTSTANDING_ATTEMPT, gate.acquire(settings, player, new Object(), "survival").join().decision());
    }

    @Test void rejectedWorkerFailsClosed() {
        var rejectingGate = new AdmissionGate(registry, task -> {
            throw new java.util.concurrent.RejectedExecutionException();
        });
        var result = rejectingGate.acquire(enabled(), player, owner, "survival").join();
        assertEquals(UNCERTAIN, result.decision());
        assertSame(registry.find(player, owner).orElseThrow(), result.entry());
        verifyNoInteractions(client);
    }

    private void stubHeld() throws Exception {
        when(client.acquireAdmission(eq(server), any(UUID.class))).thenReturn(Optional.of("a".repeat(32)));
        when(client.releaseAdmission(eq(server), any(UUID.class), eq("a".repeat(32)))).thenReturn(true);
    }

    @Test void cancellationDuringAcquirePreventsAuthorizationAndRemovesEntry() throws Exception {
        stubHeld();
        var future = gate.acquire(enabled(), player, owner, "survival");
        var cleanup = gate.cancel(player, owner);
        tasks.remove().run();
        assertEquals(CANCELLED, future.join().decision());
        assertFalse(gate.isCurrentReservation(player, owner, future.join()));
        assertEquals(1, registry.outstandingCount());
        tasks.remove().run();
        assertTrue(cleanup.join());
        assertEquals(0, registry.outstandingCount());
    }

    @Test void heldResultBecomesInvalidWhenCancellationStarts() throws Exception {
        stubHeld();
        var future = gate.acquire(enabled(), player, owner, "survival");
        tasks.remove().run();
        var result = future.join();
        assertTrue(gate.isCurrentReservation(player, owner, result));
        var cleanup = gate.cancel(player, owner);
        assertFalse(gate.isCurrentReservation(player, owner, result));
        tasks.remove().run();
        assertTrue(cleanup.join());
        assertEquals(0, registry.outstandingCount());
    }

    @Test void staleOwnerCannotCancelReplacementReservation() throws Exception {
        stubHeld();
        var first = gate.acquire(enabled(), player, owner, "survival");
        tasks.remove().run();
        var cleanup = gate.cancel(player, owner);
        tasks.remove().run();
        assertTrue(cleanup.join());
        var replacement = new Object();
        var second = gate.acquire(enabled(), player, replacement, "survival");
        tasks.remove().run();
        assertTrue(gate.cancel(player, owner).join());
        assertTrue(gate.isCurrentReservation(player, replacement, second.join()));
        assertFalse(gate.isCurrentReservation(player, replacement, first.join()));
        assertTrue(tasks.isEmpty());
        verify(client, times(1)).releaseAdmission(any(), any(), any());
    }

    @Test void unsuccessfulCleanupRetainsEntryAndBlocksReplacement() throws Exception {
        stubHeld();
        when(client.releaseAdmission(eq(server), any(UUID.class), anyString())).thenReturn(false);
        var future = gate.acquire(enabled(), player, owner, "survival");
        tasks.remove().run();
        var cleanup = gate.cancel(player, owner);
        tasks.remove().run();
        assertFalse(cleanup.join());
        assertFalse(gate.isCurrentReservation(player, owner, future.join()));
        assertEquals(1, registry.outstandingCount());
        assertEquals(OUTSTANDING_ATTEMPT, gate.acquire(enabled(), player, new Object(), "survival").join().decision());
    }

    @Test void cancelledCallerFutureDoesNotPreventDeniedEntryCleanup() throws Exception {
        when(client.acquireAdmission(eq(server), any(UUID.class))).thenReturn(Optional.empty());
        var future = gate.acquire(enabled(), player, owner, "survival");
        assertTrue(future.cancel(false));
        tasks.remove().run();
        assertEquals(0, registry.outstandingCount());
    }

    @Test void cancelledCleanupFutureDoesNotPreventRegistryRemoval() throws Exception {
        stubHeld();
        gate.acquire(enabled(), player, owner, "survival");
        tasks.remove().run();
        var cleanup = gate.cancel(player, owner);
        assertTrue(cleanup.cancel(false));
        tasks.remove().run();
        assertEquals(0, registry.outstandingCount());
    }

    @Test void dispatchRequiresExactPlayerOwnerAndEntry() throws Exception {
        stubHeld();
        var future = gate.acquire(enabled(), player, owner, "survival");
        tasks.remove().run();
        var result = future.join();
        assertTrue(gate.claimDispatch(UUID.randomUUID(), owner, result).isEmpty());
        assertTrue(gate.claimDispatch(player, new Object(), result).isEmpty());
        assertTrue(gate.claimDispatch(player, owner, null).isEmpty());
        var dispatch = gate.claimDispatch(player, owner, result).orElseThrow();
        assertTrue(gate.claimDispatch(player, owner, result).isEmpty());
        var cleanup = dispatch.finish();
        tasks.remove().run();
        assertTrue(cleanup.join());
        assertEquals(0, registry.outstandingCount());
    }

    @Test void cancellationBeforeClaimRejectsDispatch() throws Exception {
        stubHeld();
        var future = gate.acquire(enabled(), player, owner, "survival");
        tasks.remove().run();
        var cleanup = gate.cancel(player, owner);
        assertTrue(gate.claimDispatch(player, owner, future.join()).isEmpty());
        tasks.remove().run();
        assertTrue(cleanup.join());
    }

    @Test void cancellationAfterClaimWaitsForDispatchCompletion() throws Exception {
        stubHeld();
        var future = gate.acquire(enabled(), player, owner, "survival");
        tasks.remove().run();
        var dispatch = gate.claimDispatch(player, owner, future.join()).orElseThrow();
        var cancellation = gate.cancel(player, owner);
        assertFalse(cancellation.isDone());
        assertTrue(tasks.isEmpty());
        assertEquals(OUTSTANDING_ATTEMPT, gate.acquire(enabled(), player, new Object(), "survival").join().decision());
        var completion = dispatch.finish();
        assertEquals(1, tasks.size());
        tasks.remove().run();
        assertTrue(completion.join());
        assertTrue(cancellation.join());
        assertEquals(0, registry.outstandingCount());
        verify(client, times(1)).releaseAdmission(any(), any(), any());
    }

    @Test void staleDispatchCompletionCannotRemoveReplacement() throws Exception {
        stubHeld();
        var first = gate.acquire(enabled(), player, owner, "survival");
        tasks.remove().run();
        var oldDispatch = gate.claimDispatch(player, owner, first.join()).orElseThrow();
        var cleanup = oldDispatch.finish();
        tasks.remove().run();
        assertTrue(cleanup.join());
        var second = gate.acquire(enabled(), player, owner, "survival");
        tasks.remove().run();
        assertTrue(oldDispatch.finish().join());
        assertTrue(gate.claimDispatch(player, owner, first.join()).isEmpty());
        assertTrue(gate.isCurrentReservation(player, owner, second.join()));
        assertEquals(1, registry.outstandingCount());
        verify(client, times(1)).releaseAdmission(any(), any(), any());
    }

    @Test void failedDispatchCleanupRetainsReservation() throws Exception {
        stubHeld();
        when(client.releaseAdmission(eq(server), any(UUID.class), anyString())).thenReturn(false);
        var future = gate.acquire(enabled(), player, owner, "survival");
        tasks.remove().run();
        var dispatch = gate.claimDispatch(player, owner, future.join()).orElseThrow();
        var cleanup = dispatch.finish();
        tasks.remove().run();
        assertFalse(cleanup.join());
        assertEquals(1, registry.outstandingCount());
        assertEquals(AdmissionReservation.State.UNCERTAIN, future.join().entry().reservation().state());
        assertTrue(gate.claimDispatch(player, owner, future.join()).isEmpty());
    }

    @Test void cancellingDispatchCompletionObserverDoesNotPreventCleanup() throws Exception {
        stubHeld();
        var future = gate.acquire(enabled(), player, owner, "survival");
        tasks.remove().run();
        var dispatch = gate.claimDispatch(player, owner, future.join()).orElseThrow();
        assertTrue(dispatch.finish().cancel(false));
        tasks.remove().run();
        assertEquals(0, registry.outstandingCount());
        assertTrue(dispatch.finish().join());
        verify(client, times(1)).releaseAdmission(any(), any(), any());
    }

    @Test void exactAttemptCancellationReleasesOnlyItsEntry() throws Exception {
        stubHeld();
        var first = gate.acquire(enabled(), player, owner, "survival");
        tasks.remove().run();
        var result = first.join();
        var cleanup = gate.cancelAttempt(player, owner, result);
        assertFalse(cleanup.isDone());
        assertFalse(gate.isCurrentReservation(player, owner, result));
        tasks.remove().run();
        assertTrue(cleanup.join());
        assertEquals(0, registry.outstandingCount());
        verify(client).releaseAdmission(server, result.entry().reservation().requestId(), "a".repeat(32));
    }

    @Test void staleAttemptCannotCancelReplacementWithSameOwner() throws Exception {
        stubHeld();
        var first = gate.acquire(enabled(), player, owner, "survival");
        tasks.remove().run();
        var cleanup = gate.cancelAttempt(player, owner, first.join());
        tasks.remove().run();
        assertTrue(cleanup.join());
        var second = gate.acquire(enabled(), player, owner, "survival");
        tasks.remove().run();
        assertFalse(gate.cancelAttempt(player, owner, first.join()).join());
        assertTrue(gate.isCurrentReservation(player, owner, second.join()));
        assertTrue(tasks.isEmpty());
        verify(client, times(1)).releaseAdmission(any(), any(), any());
    }

    @Test void wrongOwnerOrPlayerCannotCancelExactAttempt() throws Exception {
        stubHeld();
        var first = gate.acquire(enabled(), player, owner, "survival");
        tasks.remove().run();
        assertFalse(gate.cancelAttempt(player, new Object(), first.join()).join());
        assertFalse(gate.cancelAttempt(UUID.randomUUID(), owner, first.join()).join());
        assertTrue(gate.isCurrentReservation(player, owner, first.join()));
        assertTrue(tasks.isEmpty());
        verify(client, never()).releaseAdmission(any(), any(), any());
    }

    @Test void missingAttemptDoesNotCancelCurrentReservation() throws Exception {
        stubHeld();
        var first = gate.acquire(enabled(), player, owner, "survival");
        tasks.remove().run();
        assertTrue(gate.cancelAttempt(player, owner, null).join());
        assertTrue(gate.cancelAttempt(player, owner, new AdmissionGate.Result(DENIED, null)).join());
        assertTrue(gate.isCurrentReservation(player, owner, first.join()));
        assertTrue(tasks.isEmpty());
    }

    @Test void failedExactAttemptCleanupRetainsUncertainEntry() throws Exception {
        stubHeld();
        when(client.releaseAdmission(eq(server), any(UUID.class), anyString())).thenReturn(false);
        var first = gate.acquire(enabled(), player, owner, "survival");
        tasks.remove().run();
        var cleanup = gate.cancelAttempt(player, owner, first.join());
        tasks.remove().run();
        assertFalse(cleanup.join());
        assertSame(first.join().entry(), registry.find(player, owner).orElseThrow());
        assertEquals(AdmissionReservation.State.UNCERTAIN, first.join().entry().reservation().state());
        assertEquals(OUTSTANDING_ATTEMPT, gate.acquire(enabled(), player, owner, "survival").join().decision());
    }
}
