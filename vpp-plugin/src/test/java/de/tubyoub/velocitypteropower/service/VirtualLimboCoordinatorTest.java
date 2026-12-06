package de.tubyoub.velocitypteropower.service;

import com.velocitypowered.api.proxy.Player;
import com.velocitypowered.api.proxy.server.RegisteredServer;
import com.velocitypowered.api.proxy.server.ServerInfo;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.net.InetSocketAddress;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class VirtualLimboCoordinatorTest {
    private final UUID id = UUID.randomUUID();
    private final Player player = mock(Player.class);
    private final RegisteredServer target = mock(RegisteredServer.class);
    private final VirtualLimboGateway gateway = mock(VirtualLimboGateway.class);
    private final VirtualLimboGateway.Session handle = mock(VirtualLimboGateway.Session.class);
    private final VirtualLimboCoordinator coordinator = new VirtualLimboCoordinator(gateway);
    private VirtualLimboGateway.EntryListener listener;

    @BeforeEach void setup() {
        when(player.getUniqueId()).thenReturn(id);
        when(target.getServerInfo()).thenReturn(new ServerInfo("sv02", new InetSocketAddress("localhost", 25568)));
        doAnswer(invocation -> {
            listener = invocation.getArgument(1);
            return null;
        }).when(gateway).enter(eq(player), any());
    }

    private void enter() {
        assertTrue(coordinator.enter(player, "sv02", failure -> fail(failure)));
    }

    @Test void transferRequiresReadyAndBackendConfirmation() {
        enter();
        assertTrue(coordinator.isWaitingFor(id, "sv02"));
        assertFalse(coordinator.transfer(id, target));
        listener.onReady(handle);
        assertTrue(coordinator.transfer(id, target));
        assertFalse(coordinator.transfer(id, target));
        verify(handle).transfer(target);
        var ticket = coordinator.find(id).orElseThrow().ticket();
        listener.onExit();
        assertTrue(coordinator.isWaitingFor(id, "sv02"));
        assertFalse(coordinator.confirm(ticket, "sv03"));
        assertTrue(coordinator.confirm(ticket, "sv02"));
        assertTrue(coordinator.find(id).isEmpty());
    }

    @Test void timeoutOnlyExpiresMatchingInFlightTransfer() {
        enter();
        var ticket = coordinator.find(id).orElseThrow().ticket();
        assertFalse(coordinator.expireTransfer(ticket));
        listener.onReady(handle);
        assertFalse(coordinator.expireTransfer(ticket));
        assertTrue(coordinator.transfer(id, target));
        assertTrue(coordinator.expireTransfer(ticket));
        assertFalse(coordinator.confirm(ticket, "sv02"));
        enter();
        assertFalse(coordinator.expireTransfer(ticket));
        assertTrue(coordinator.isWaitingFor(id, "sv02"));
    }

    @Test void confirmedTransferCannotBeExpired() {
        enter();
        listener.onReady(handle);
        var ticket = coordinator.find(id).orElseThrow().ticket();
        assertTrue(coordinator.transfer(id, target));
        assertTrue(coordinator.confirm(ticket, "sv02"));
        assertFalse(coordinator.expireTransfer(ticket));
    }

    @Test void independentPlayersKeepSeparateReservationsAndTransfers() {
        Player second = mock(Player.class);
        UUID secondId = UUID.randomUUID();
        when(second.getUniqueId()).thenReturn(secondId);
        var callbacks = new java.util.HashMap<UUID, VirtualLimboGateway.EntryListener>();
        doAnswer(invocation -> {
            Player joining = invocation.getArgument(0);
            callbacks.put(joining.getUniqueId(), invocation.getArgument(1));
            return null;
        }).when(gateway).enter(any(Player.class), any());

        enter();
        assertTrue(coordinator.enter(second, "sv02", failure -> fail(failure)));
        var firstTicket = coordinator.find(player).orElseThrow().ticket();
        var secondTicket = coordinator.find(second).orElseThrow().ticket();
        var firstHandle = mock(VirtualLimboGateway.Session.class);
        var secondHandle = mock(VirtualLimboGateway.Session.class);
        callbacks.get(id).onReady(firstHandle);
        callbacks.get(secondId).onReady(secondHandle);

        assertTrue(coordinator.transfer(player, target));
        verify(firstHandle).transfer(target);
        verify(secondHandle, never()).transfer(any());
        assertTrue(coordinator.confirm(firstTicket, "sv02"));
        assertTrue(coordinator.find(player).isEmpty());
        assertEquals(secondTicket, coordinator.find(second).orElseThrow().ticket());
        assertTrue(coordinator.transfer(second, target));
        verify(secondHandle).transfer(target);
        assertTrue(coordinator.confirm(secondTicket, "sv02"));
        assertTrue(coordinator.find(second).isEmpty());
    }

    @Test void expiredEntryCannotCancelReplacementViaLateFailure() {
        enter();
        var staleListener = listener;
        var expired = coordinator.find(player).orElseThrow().ticket();
        assertTrue(coordinator.expireEntry(expired));
        enter();
        var replacement = coordinator.find(player).orElseThrow().ticket();

        staleListener.onFailure(new IllegalStateException("late provider error"));
        staleListener.onExit();
        assertEquals(replacement, coordinator.find(player).orElseThrow().ticket());
        assertFalse(coordinator.expireEntry(expired));
        assertFalse(coordinator.cancel(expired));
    }

    @Test void duplicateEntryRejected() {
        enter();
        assertFalse(coordinator.enter(player, "sv03", failure -> fail(failure)));
        verify(gateway, times(1)).enter(eq(player), any());
    }

    @Test void exitBeforeTransferRemovesSession() {
        enter();
        listener.onReady(handle);
        listener.onExit();
        assertTrue(coordinator.find(id).isEmpty());
    }

    @Test void lateReadyAfterCancellationClosesHandle() {
        enter();
        var ticket = coordinator.find(id).orElseThrow().ticket();
        assertTrue(coordinator.cancel(ticket));
        listener.onReady(handle);
        verify(handle).close();
        assertTrue(coordinator.find(id).isEmpty());
    }

    @Test void staleExitCannotRemoveReplacement() {
        enter();
        var old = listener;
        coordinator.cancel(coordinator.find(id).orElseThrow().ticket());
        enter();
        old.onExit();
        assertTrue(coordinator.isWaitingFor(id, "sv02"));
    }

    @Test void entryFailureReleasesReservation() {
        var cause = new IllegalStateException("entry failed");
        @SuppressWarnings("unchecked")
        Consumer<Throwable> failure = mock(Consumer.class);
        assertTrue(coordinator.enter(player, "sv02", failure));
        listener.onFailure(cause);
        verify(failure).accept(cause);
        assertTrue(coordinator.find(id).isEmpty());
    }

    @Test void synchronousEntryExceptionReleasesReservationAndAllowsRetry() {
        var cause = new IllegalStateException("provider threw during entry");
        @SuppressWarnings("unchecked")
        Consumer<Throwable> failure = mock(Consumer.class);
        doThrow(cause).doAnswer(invocation -> {
            listener = invocation.getArgument(1);
            return null;
        }).when(gateway).enter(eq(player), any());

        assertTrue(coordinator.enter(player, "sv02", failure));
        verify(failure).accept(cause);
        assertTrue(coordinator.find(id).isEmpty());
        assertTrue(coordinator.find(player).isEmpty());

        enter();
        listener.onReady(handle);
        assertTrue(coordinator.transfer(player, target));
        verify(handle).transfer(target);
        assertTrue(coordinator.confirm(coordinator.find(player).orElseThrow().ticket(), "sv02"));
        assertTrue(coordinator.find(id).isEmpty());
    }

    @Test void shutdownClosesReadySessionBeforeDisposalAndRejectsEntry() {
        enter();
        listener.onReady(handle);
        coordinator.shutdown();
        var order = inOrder(handle, gateway);
        order.verify(handle).close();
        order.verify(gateway).dispose();
        assertTrue(coordinator.find(id).isEmpty());
        assertFalse(coordinator.enter(player, "sv02", failure -> fail(failure)));
        coordinator.shutdown();
        verify(gateway, times(1)).dispose();
    }

    @Test void lateReadyAfterShutdownDoesNotRestoreSession() {
        enter();
        coordinator.shutdown();
        listener.onReady(handle);
        verify(handle).close();
        assertTrue(coordinator.find(id).isEmpty());
    }

    @Test void shutdownDisposesProviderEvenIfHandleCloseFails() {
        enter();
        listener.onReady(handle);
        doThrow(new IllegalStateException("close failed")).when(handle).close();
        assertThrows(IllegalStateException.class, coordinator::shutdown);
        verify(gateway).dispose();
        assertTrue(coordinator.find(id).isEmpty());
        assertFalse(coordinator.enter(player, "sv02", failure -> fail(failure)));
    }

    @Test void transferFailureReleasesReservation() {
        enter();
        listener.onReady(handle);
        doThrow(new IllegalStateException("transfer failed")).when(handle).transfer(target);
        assertThrows(IllegalStateException.class, () -> coordinator.transfer(id, target));
        assertTrue(coordinator.find(id).isEmpty());
    }

    @Test void onlyExactPlayerOwnsSessionAndCanTransfer() {
        Player other = mock(Player.class);
        when(other.getUniqueId()).thenReturn(id);
        enter();
        listener.onReady(handle);
        assertTrue(coordinator.find(player).isPresent());
        assertTrue(coordinator.find(other).isEmpty());
        assertFalse(coordinator.transfer(other, target));
        verify(handle, never()).transfer(target);
        assertTrue(coordinator.transfer(player, target));
        verify(handle).transfer(target);
        var ticket = coordinator.find(player).orElseThrow().ticket();
        assertTrue(coordinator.confirm(ticket, "sv02"));
        assertTrue(coordinator.find(player).isEmpty());
    }

    @Test void staleCallbacksCannotRemoveReplacementOwnedByDifferentPlayer() {
        Player replacement = mock(Player.class);
        when(replacement.getUniqueId()).thenReturn(id);
        enter();
        var old = listener;
        var oldTicket = coordinator.find(player).orElseThrow().ticket();
        assertTrue(coordinator.cancel(oldTicket));
        assertTrue(coordinator.enter(replacement, "sv02", failure -> fail(failure)));
        var newTicket = coordinator.find(replacement).orElseThrow().ticket();
        old.onExit();
        old.onFailure(new IllegalStateException("stale failure"));
        old.onReady(handle);
        verify(handle).close();
        assertFalse(coordinator.cancel(oldTicket));
        assertFalse(coordinator.expireEntry(oldTicket));
        assertFalse(coordinator.expireTransfer(oldTicket));
        assertFalse(coordinator.confirm(oldTicket, "sv02"));
        assertTrue(coordinator.find(player).isEmpty());
        assertEquals(newTicket, coordinator.find(replacement).orElseThrow().ticket());
    }

    @Test void entryTimeoutAllowsNewOwner() {
        Player replacement = mock(Player.class);
        when(replacement.getUniqueId()).thenReturn(id);
        enter();
        var ticket = coordinator.find(player).orElseThrow().ticket();
        assertTrue(coordinator.expireEntry(ticket));
        assertTrue(coordinator.find(player).isEmpty());
        assertTrue(coordinator.enter(replacement, "sv02", failure -> fail(failure)));
        assertTrue(coordinator.find(replacement).isPresent());
        assertTrue(coordinator.find(player).isEmpty());
    }

    @Test void transferTimeoutAllowsNewOwner() {
        Player replacement = mock(Player.class);
        when(replacement.getUniqueId()).thenReturn(id);
        enter();
        listener.onReady(handle);
        assertTrue(coordinator.transfer(player, target));
        var ticket = coordinator.find(player).orElseThrow().ticket();
        assertTrue(coordinator.expireTransfer(ticket));
        assertTrue(coordinator.enter(replacement, "sv02", failure -> fail(failure)));
        assertTrue(coordinator.find(player).isEmpty());
        assertTrue(coordinator.find(replacement).isPresent());
        assertFalse(coordinator.transfer(player, target));
    }

    @Test void duplicateReadyDoesNotCloseActiveHandle() {
        enter();
        listener.onReady(handle);
        listener.onReady(handle);
        verify(handle, never()).close();
        assertTrue(coordinator.transfer(player, target));
    }

    @Test void duplicateReadyAfterShutdownClosesHandleOnlyOnce() {
        enter();
        listener.onReady(handle);
        coordinator.shutdown();
        listener.onReady(handle);
        listener.onReady(handle);
        coordinator.shutdown();
        verify(handle, times(1)).close();
        verify(gateway, times(1)).dispose();
        assertTrue(coordinator.find(player).isEmpty());
        assertFalse(coordinator.transfer(player, target));
    }

    @Test void repeatedLateReadyAfterEntryTimeoutClosesOnlyOnce() {
        enter();
        var ticket = coordinator.find(player).orElseThrow().ticket();
        assertTrue(coordinator.expireEntry(ticket));
        listener.onReady(handle);
        listener.onReady(handle);
        coordinator.shutdown();
        verify(handle, times(1)).close();
        assertTrue(coordinator.find(player).isEmpty());
    }

    @Test void failedCloseIsNotRepeatedByLateReady() {
        enter();
        listener.onReady(handle);
        doThrow(new IllegalStateException("close failed")).when(handle).close();
        assertThrows(IllegalStateException.class, coordinator::shutdown);
        listener.onReady(handle);
        verify(handle, times(1)).close();
        verify(gateway, times(1)).dispose();
    }

    @Test void staleTransferCallbacksCannotCancelReplacementAfterTimeout() {
        enter();
        var staleListener = listener;
        staleListener.onReady(handle);
        var expired = coordinator.find(player).orElseThrow().ticket();
        assertTrue(coordinator.transfer(player, target));
        assertTrue(coordinator.expireTransfer(expired));

        enter();
        var replacement = coordinator.find(player).orElseThrow().ticket();
        var replacementHandle = mock(VirtualLimboGateway.Session.class);
        listener.onReady(replacementHandle);

        staleListener.onExit();
        staleListener.onFailure(new IllegalStateException("late transfer failure"));
        staleListener.onReady(handle);
        assertFalse(coordinator.confirm(expired, "sv02"));
        assertFalse(coordinator.cancel(expired));
        assertEquals(replacement, coordinator.find(player).orElseThrow().ticket());
        assertTrue(coordinator.transfer(player, target));
        verify(replacementHandle).transfer(target);
        verify(handle, times(1)).transfer(target);
        verify(handle, never()).close();
    }

    @Test void staleReadyCannotDisconnectReplacementOnSamePlayer() {
        enter();
        var old = listener;
        assertTrue(coordinator.expireEntry(coordinator.find(player).orElseThrow().ticket()));
        enter();
        var replacement = coordinator.find(player).orElseThrow().ticket();
        var newHandle = mock(VirtualLimboGateway.Session.class);
        old.onReady(handle);
        verify(handle, never()).close();
        listener.onReady(newHandle);
        old.onReady(handle);
        verify(handle, never()).close();
        assertEquals(replacement, coordinator.find(player).orElseThrow().ticket());
        assertTrue(coordinator.transfer(player, target));
        verify(newHandle).transfer(target);
    }

    @Test void shutdownDefersDisposalWhileEntryCallIsRunning() throws Exception {
        var started = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        doAnswer(invocation -> {
            started.countDown();
            assertTrue(release.await(5, TimeUnit.SECONDS));
            return null;
        }).when(gateway).enter(eq(player), any());
        var executor = Executors.newFixedThreadPool(2);
        try {
            var entry = executor.submit(() -> coordinator.enter(player, "sv02", cause -> fail(cause)));
            assertTrue(started.await(5, TimeUnit.SECONDS));
            executor.submit(coordinator::shutdown).get(2, TimeUnit.SECONDS);
            verify(gateway, never()).dispose();
            release.countDown();
            assertTrue(entry.get(5, TimeUnit.SECONDS));
            verify(gateway, times(1)).dispose();
            assertTrue(coordinator.find(id).isEmpty());
        } finally {
            release.countDown();
            executor.shutdownNow();
        }
    }

    @Test void shutdownDefersDisposalWhileTransferCallIsRunning() throws Exception {
        enter();
        listener.onReady(handle);
        var started = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        doAnswer(invocation -> {
            started.countDown();
            assertTrue(release.await(5, TimeUnit.SECONDS));
            return null;
        }).when(handle).transfer(target);
        var executor = Executors.newFixedThreadPool(2);
        try {
            var transfer = executor.submit(() -> coordinator.transfer(player, target));
            assertTrue(started.await(5, TimeUnit.SECONDS));
            executor.submit(coordinator::shutdown).get(2, TimeUnit.SECONDS);
            verify(gateway, never()).dispose();
            release.countDown();
            assertTrue(transfer.get(5, TimeUnit.SECONDS));
            verify(gateway, times(1)).dispose();
            assertTrue(coordinator.find(id).isEmpty());
        } finally {
            release.countDown();
            executor.shutdownNow();
        }
    }

    @Test void cancellationBlocksReplacementButDoesNotHoldCoordinatorMonitor() throws Exception {
        enter();
        listener.onReady(handle);
        var ticket = coordinator.find(id).orElseThrow().ticket();
        var started = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        doAnswer(invocation -> {
            started.countDown();
            assertTrue(release.await(5, TimeUnit.SECONDS));
            return null;
        }).when(handle).close();
        var executor = Executors.newFixedThreadPool(2);
        try {
            var cancel = executor.submit(() -> coordinator.cancel(ticket));
            assertTrue(started.await(5, TimeUnit.SECONDS));
            assertFalse(executor.submit(() -> coordinator.enter(player, "sv02", cause -> fail(cause)))
                    .get(2, TimeUnit.SECONDS));
            executor.submit(coordinator::shutdown).get(2, TimeUnit.SECONDS);
            verify(gateway, never()).dispose();
            release.countDown();
            assertTrue(cancel.get(5, TimeUnit.SECONDS));
            verify(gateway, times(1)).dispose();
        } finally {
            release.countDown();
            executor.shutdownNow();
        }
    }
}
