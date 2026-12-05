package de.tubyoub.velocitypteropower.service;

import com.velocitypowered.api.event.Continuation;
import org.junit.jupiter.api.Test;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.function.Consumer;
import static org.mockito.Mockito.*;
import static org.junit.jupiter.api.Assertions.*;

class AdmissionEventTaskTest {
    private final AdmissionGate gate = mock(AdmissionGate.class);
    private final PowerCoordinatorSettings settings = PowerCoordinatorSettings.disabled();
    private final UUID player = UUID.randomUUID();
    private final Object owner = new Object();
    private final Continuation continuation = mock(Continuation.class);
    private final CompletableFuture<AdmissionGate.Result> pending = new CompletableFuture<>();

    private void execute(Consumer<AdmissionGate.Result> completion) {
        when(gate.acquire(settings, player, owner, "survival")).thenReturn(pending);
        AdmissionEventTask.acquire(gate, settings, player, owner, "survival", completion)
                .execute(continuation);
    }

    @Test void waitsForDecisionBeforeResuming() {
        var result = new AdmissionGate.Result(AdmissionGate.Decision.RESERVED, null);
        var observed = new java.util.ArrayList<AdmissionGate.Result>();
        execute(observed::add);
        verifyNoInteractions(continuation);
        assertTrue(observed.isEmpty());
        pending.complete(result);
        assertEquals(java.util.List.of(result), observed);
        verify(continuation).resume();
        verifyNoMoreInteractions(continuation);
    }

    @Test void deniedDecisionIsDeliveredBeforeResume() {
        var result = new AdmissionGate.Result(AdmissionGate.Decision.DENIED, null);
        execute(actual -> {
            assertSame(result, actual);
            verifyNoInteractions(continuation);
        });
        pending.complete(result);
        verify(continuation).resume();
        verifyNoMoreInteractions(continuation);
    }

    @Test void exceptionalFutureNotifiesContinuation() {
        var failure = new IllegalStateException("acquire failed");
        var observed = new java.util.ArrayList<AdmissionGate.Result>();
        execute(observed::add);
        pending.completeExceptionally(failure);
        assertTrue(observed.isEmpty());
        verify(continuation).resumeWithException(failure);
        verifyNoMoreInteractions(continuation);
    }

    @Test void completionCallbackFailureNotifiesContinuation() {
        var failure = new IllegalStateException("callback failed");
        execute(result -> { throw failure; });
        pending.complete(new AdmissionGate.Result(AdmissionGate.Decision.DENIED, null));
        verify(continuation).resumeWithException(failure);
        verifyNoMoreInteractions(continuation);
    }

    @Test void synchronousAcquireFailureNotifiesContinuation() {
        var failure = new IllegalStateException("synchronous failure");
        when(gate.acquire(settings, player, owner, "survival")).thenThrow(failure);
        var observed = new java.util.ArrayList<AdmissionGate.Result>();
        AdmissionEventTask.acquire(gate, settings, player, owner, "survival", observed::add)
                .execute(continuation);
        assertTrue(observed.isEmpty());
        verify(continuation).resumeWithException(failure);
        verifyNoMoreInteractions(continuation);
    }

    private AdmissionGate.Result reservedResult() {
        return new AdmissionGate.Result(AdmissionGate.Decision.RESERVED,
                mock(AdmissionRegistry.Entry.class));
    }

    @Test void callbackFailureWaitsForExactAttemptCleanup() {
        var result = reservedResult();
        var failure = new IllegalStateException("callback failed");
        var cleanup = new CompletableFuture<Boolean>();
        when(gate.cancelAttempt(player, owner, result)).thenReturn(cleanup);
        execute(value -> { throw failure; });
        pending.complete(result);
        verify(gate).cancelAttempt(player, owner, result);
        verifyNoInteractions(continuation);
        cleanup.complete(true);
        verify(continuation).resumeWithException(failure);
        assertEquals(0, failure.getSuppressed().length);
        verifyNoMoreInteractions(continuation);
    }

    @Test void unconfirmedCleanupPreservesOriginalFailure() {
        var result = reservedResult();
        var failure = new IllegalStateException("callback failed");
        when(gate.cancelAttempt(player, owner, result))
                .thenReturn(CompletableFuture.completedFuture(false));
        execute(value -> { throw failure; });
        pending.complete(result);
        verify(continuation).resumeWithException(failure);
        assertEquals(1, failure.getSuppressed().length);
        assertEquals("Admission cleanup not confirmed", failure.getSuppressed()[0].getMessage());
        verifyNoMoreInteractions(continuation);
    }

    @Test void exceptionalCleanupPreservesBothFailures() {
        var result = reservedResult();
        var failure = new IllegalStateException("callback failed");
        var cleanupFailure = new IllegalStateException("cleanup failed");
        when(gate.cancelAttempt(player, owner, result))
                .thenReturn(CompletableFuture.failedFuture(cleanupFailure));
        execute(value -> { throw failure; });
        pending.complete(result);
        verify(continuation).resumeWithException(failure);
        assertArrayEquals(new Throwable[]{cleanupFailure}, failure.getSuppressed());
        verifyNoMoreInteractions(continuation);
    }

    @Test void synchronousCleanupFailurePreservesBothFailures() {
        var result = reservedResult();
        var failure = new IllegalStateException("callback failed");
        var cleanupFailure = new IllegalStateException("cleanup failed");
        when(gate.cancelAttempt(player, owner, result)).thenThrow(cleanupFailure);
        execute(value -> { throw failure; });
        pending.complete(result);
        verify(continuation).resumeWithException(failure);
        assertArrayEquals(new Throwable[]{cleanupFailure}, failure.getSuppressed());
        verifyNoMoreInteractions(continuation);
    }
}
