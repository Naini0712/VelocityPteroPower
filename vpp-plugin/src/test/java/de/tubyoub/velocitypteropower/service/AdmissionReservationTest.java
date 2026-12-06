package de.tubyoub.velocitypteropower.service;

import org.junit.jupiter.api.Test;
import java.io.IOException;
import java.util.ArrayDeque;
import java.util.Optional;
import java.util.Queue;
import java.util.UUID;
import java.util.concurrent.CompletionException;
import java.util.concurrent.RejectedExecutionException;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;
import static de.tubyoub.velocitypteropower.service.AdmissionReservation.State.*;

class AdmissionReservationTest {
    private final UUID server = UUID.randomUUID();
    private final String token = "a".repeat(32);
    private final PowerCoordinatorClient client = mock(PowerCoordinatorClient.class);
    private final Queue<Runnable> tasks = new ArrayDeque<>();
    private final AdmissionReservation reservation =
            new AdmissionReservation(client, tasks::add, server);

    private void runTask() {
        tasks.remove().run();
    }

    private void acquireHeld() throws Exception {
        when(client.acquireAdmission(server, reservation.requestId())).thenReturn(Optional.of(token));
        var result = reservation.acquire();
        runTask();
        assertTrue(result.join());
        assertEquals(HELD, reservation.state());
    }

    @Test void successfulLifecycleIsAsynchronous() throws Exception {
        assertEquals(NEW, reservation.state());
        when(client.acquireAdmission(server, reservation.requestId())).thenReturn(Optional.of(token));
        var acquire = reservation.acquire();
        assertEquals(ACQUIRING, reservation.state());
        assertFalse(acquire.isDone());
        verifyNoInteractions(client);
        runTask();
        assertTrue(acquire.join());
        assertEquals(HELD, reservation.state());
        when(client.releaseAdmission(server, reservation.requestId(), token)).thenReturn(true);
        var release = reservation.release();
        assertEquals(RELEASING, reservation.state());
        assertFalse(release.isDone());
        runTask();
        assertTrue(release.join());
        assertEquals(RELEASED, reservation.state());
        assertTrue(reservation.release().join());
        verify(client, times(1)).releaseAdmission(server, reservation.requestId(), token);
    }

    @Test void deniedReservationDoesNotReleaseRemotely() throws Exception {
        when(client.acquireAdmission(server, reservation.requestId())).thenReturn(Optional.empty());
        var result = reservation.acquire();
        runTask();
        assertFalse(result.join());
        assertEquals(DENIED, reservation.state());
        assertTrue(reservation.release().join());
        verify(client, never()).releaseAdmission(any(), any(), any());
    }

    @Test void duplicateAcquireAndPrematureReleaseAreRejected() throws Exception {
        when(client.acquireAdmission(server, reservation.requestId())).thenReturn(Optional.of(token));
        var first = reservation.acquire();
        assertThrows(CompletionException.class, () -> reservation.acquire().join());
        assertThrows(CompletionException.class, () -> reservation.release().join());
        assertEquals(1, tasks.size());
        runTask();
        assertTrue(first.join());
        verify(client, times(1)).acquireAdmission(server, reservation.requestId());
    }

    @Test void duplicateReleaseWhileInFlightIsRejected() throws Exception {
        acquireHeld();
        when(client.releaseAdmission(server, reservation.requestId(), token)).thenReturn(true);
        var first = reservation.release();
        assertThrows(CompletionException.class, () -> reservation.release().join());
        assertEquals(1, tasks.size());
        runTask();
        assertTrue(first.join());
        verify(client, times(1)).releaseAdmission(server, reservation.requestId(), token);
    }

    @Test void failedAcquireRemainsUncertain() throws Exception {
        when(client.acquireAdmission(server, reservation.requestId())).thenThrow(new IOException("lost response"));
        var result = reservation.acquire();
        runTask();
        assertThrows(CompletionException.class, result::join);
        assertEquals(UNCERTAIN, reservation.state());
        assertThrows(CompletionException.class, () -> reservation.acquire().join());
        assertThrows(CompletionException.class, () -> reservation.release().join());
    }

    @Test void failedReleaseRemainsUncertain() throws Exception {
        acquireHeld();
        when(client.releaseAdmission(server, reservation.requestId(), token)).thenThrow(new IOException("lost response"));
        var result = reservation.release();
        runTask();
        assertThrows(CompletionException.class, result::join);
        assertEquals(UNCERTAIN, reservation.state());
    }

    @Test void rejectedReleaseRemainsUncertain() throws Exception {
        acquireHeld();
        when(client.releaseAdmission(server, reservation.requestId(), token)).thenReturn(false);
        var result = reservation.release();
        runTask();
        assertFalse(result.join());
        assertEquals(UNCERTAIN, reservation.state());
    }

    @Test void executorRejectionDoesNotAuthorizeAdmission() {
        var rejected = new AdmissionReservation(client, task -> {
            throw new RejectedExecutionException();
        }, server);
        assertThrows(CompletionException.class, () -> rejected.acquire().join());
        assertEquals(UNCERTAIN, rejected.state());
        verifyNoInteractions(client);
    }

    @Test void separateAttemptsHaveDistinctRequestIds() {
        var another = new AdmissionReservation(client, tasks::add, server);
        assertNotEquals(reservation.requestId(), another.requestId());
    }

    @Test void cancellationBeforeAcquirePreventsTransport() {
        assertTrue(reservation.cancel().join());
        assertEquals(DENIED, reservation.state());
        assertThrows(CompletionException.class, () -> reservation.acquire().join());
        verifyNoInteractions(client);
    }

    @Test void cancellationDuringAcquireReleasesLateTokenExactlyOnce() throws Exception {
        when(client.acquireAdmission(server, reservation.requestId())).thenReturn(Optional.of(token));
        when(client.releaseAdmission(server, reservation.requestId(), token)).thenReturn(true);
        reservation.acquire();
        var first = reservation.cancel();
        var second = reservation.cancel();
        assertFalse(first.isDone());
        assertEquals(1, tasks.size());
        runTask();
        assertEquals(RELEASING, reservation.state());
        assertFalse(second.isDone());
        assertEquals(1, tasks.size());
        runTask();
        assertTrue(first.join());
        assertTrue(second.join());
        assertEquals(RELEASED, reservation.state());
        verify(client, times(1)).releaseAdmission(server, reservation.requestId(), token);
    }

    @Test void cancellationDuringDeniedAcquireNeedsNoRemoteRelease() throws Exception {
        when(client.acquireAdmission(server, reservation.requestId())).thenReturn(Optional.empty());
        reservation.acquire();
        var cleanup = reservation.cancel();
        runTask();
        assertTrue(cleanup.join());
        assertEquals(DENIED, reservation.state());
        assertTrue(tasks.isEmpty());
        verify(client, never()).releaseAdmission(any(), any(), any());
    }

    @Test void cancellationDuringAmbiguousAcquireRetainsUncertainty() throws Exception {
        when(client.acquireAdmission(server, reservation.requestId())).thenThrow(new IOException());
        reservation.acquire();
        var cleanup = reservation.cancel();
        runTask();
        assertThrows(CompletionException.class, cleanup::join);
        assertEquals(UNCERTAIN, reservation.state());
        verify(client, never()).releaseAdmission(any(), any(), any());
    }

    @Test void cancellationJoinsExistingRelease() throws Exception {
        acquireHeld();
        when(client.releaseAdmission(server, reservation.requestId(), token)).thenReturn(true);
        var release = reservation.release();
        var cleanup = reservation.cancel();
        assertEquals(1, tasks.size());
        runTask();
        assertTrue(release.join());
        assertTrue(cleanup.join());
        verify(client, times(1)).releaseAdmission(server, reservation.requestId(), token);
    }

    @Test void cancellationWithFailedReleaseRetainsUncertainty() throws Exception {
        acquireHeld();
        when(client.releaseAdmission(server, reservation.requestId(), token)).thenThrow(new IOException());
        var cleanup = reservation.cancel();
        runTask();
        assertThrows(CompletionException.class, cleanup::join);
        assertEquals(UNCERTAIN, reservation.state());
    }

    @Test void cancellingReturnedFuturesDoesNotSuppressCleanup() throws Exception {
        when(client.acquireAdmission(server, reservation.requestId())).thenReturn(Optional.of(token));
        when(client.releaseAdmission(server, reservation.requestId(), token)).thenReturn(true);
        var acquire = reservation.acquire();
        assertTrue(acquire.cancel(false));
        var cleanup = reservation.cancel();
        assertTrue(cleanup.cancel(false));
        runTask();
        runTask();
        assertTrue(reservation.cancel().join());
        assertEquals(RELEASED, reservation.state());
        verify(client, times(1)).releaseAdmission(server, reservation.requestId(), token);
    }

    @Test void completingReturnedReleaseFutureCannotFakeInternalState() throws Exception {
        acquireHeld();
        when(client.releaseAdmission(server, reservation.requestId(), token)).thenReturn(false);
        var release = reservation.release();
        assertTrue(release.complete(true));
        var cleanup = reservation.cancel();
        assertFalse(cleanup.isDone());
        runTask();
        assertFalse(cleanup.join());
        assertEquals(UNCERTAIN, reservation.state());
    }

    @Test void dispatchRequiresHeldReservationAndCanOnlyBeClaimedOnce() throws Exception {
        assertFalse(reservation.claimDispatch());
        acquireHeld();
        assertTrue(reservation.claimDispatch());
        assertFalse(reservation.claimDispatch());
        reservation.finishDispatch();
        assertFalse(reservation.claimDispatch());
    }

    @Test void cancellationBeforeDispatchPreventsClaim() throws Exception {
        acquireHeld();
        when(client.releaseAdmission(server, reservation.requestId(), token)).thenReturn(true);
        var cleanup = reservation.cancel();
        assertFalse(reservation.claimDispatch());
        runTask();
        assertTrue(cleanup.join());
        assertFalse(reservation.claimDispatch());
    }

    @Test void cancellationDuringDispatchDefersReleaseUntilSettled() throws Exception {
        acquireHeld();
        when(client.releaseAdmission(server, reservation.requestId(), token)).thenReturn(true);
        assertTrue(reservation.claimDispatch());
        var cleanup = reservation.cancel();
        var duplicate = reservation.cancel();
        assertFalse(cleanup.isDone());
        assertFalse(reservation.isUsable());
        assertEquals(HELD, reservation.state());
        assertTrue(tasks.isEmpty());
        verify(client, never()).releaseAdmission(any(), any(), any());
        reservation.finishDispatch();
        reservation.finishDispatch();
        assertEquals(1, tasks.size());
        runTask();
        assertTrue(cleanup.join());
        assertTrue(duplicate.join());
        assertEquals(RELEASED, reservation.state());
        verify(client, times(1)).releaseAdmission(server, reservation.requestId(), token);
    }

    @Test void explicitReleaseCannotBypassPendingDispatch() throws Exception {
        acquireHeld();
        when(client.releaseAdmission(server, reservation.requestId(), token)).thenReturn(true);
        assertTrue(reservation.claimDispatch());
        assertThrows(CompletionException.class, () -> reservation.release().join());
        assertEquals(HELD, reservation.state());
        assertTrue(tasks.isEmpty());
        reservation.finishDispatch();
        var release = reservation.release();
        runTask();
        assertTrue(release.join());
    }

    @Test void failedDeferredReleaseRetainsUncertainty() throws Exception {
        acquireHeld();
        when(client.releaseAdmission(server, reservation.requestId(), token)).thenReturn(false);
        assertTrue(reservation.claimDispatch());
        var cleanup = reservation.cancel();
        reservation.finishDispatch();
        runTask();
        assertFalse(cleanup.join());
        assertEquals(UNCERTAIN, reservation.state());
        assertFalse(reservation.claimDispatch());
    }

    @Test void cancelledCleanupObserverDoesNotSuppressDeferredRelease() throws Exception {
        acquireHeld();
        when(client.releaseAdmission(server, reservation.requestId(), token)).thenReturn(true);
        assertTrue(reservation.claimDispatch());
        assertTrue(reservation.cancel().cancel(false));
        reservation.finishDispatch();
        runTask();
        assertTrue(reservation.cancel().join());
        assertEquals(RELEASED, reservation.state());
    }
}
