package de.tubyoub.velocitypteropower.service;

import com.velocitypowered.api.event.Continuation;
import com.velocitypowered.api.event.player.ServerPreConnectEvent;
import com.velocitypowered.api.network.ProtocolState;
import com.velocitypowered.api.proxy.Player;
import com.velocitypowered.api.proxy.ProxyServer;
import com.velocitypowered.api.proxy.server.RegisteredServer;
import com.velocitypowered.api.proxy.server.ServerInfo;
import net.kyori.adventure.text.Component;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.slf4j.Logger;
import java.net.InetSocketAddress;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class ConfigurationHoldingCoordinatorTest {
    private final UUID id = UUID.randomUUID();
    private final Player player = mock(Player.class);
    private final ProxyServer proxy = mock(ProxyServer.class);
    private final RegisteredServer target = mock(RegisteredServer.class);
    private final ServerPreConnectEvent event = mock(ServerPreConnectEvent.class);
    private final Continuation continuation = mock(Continuation.class);
    private final ScheduledExecutorService loop = mock(ScheduledExecutorService.class);
    private final ScheduledFuture<?> periodic = mock(ScheduledFuture.class);
    private final ScheduledFuture<?> timeout = mock(ScheduledFuture.class);
    private final Runnable send = mock(Runnable.class);
    private final Runnable enqueue = mock(Runnable.class);
    private final ConfigurationHoldingGateway gateway = mock(ConfigurationHoldingGateway.class);
    private final ConfigurationHoldingCoordinator coordinator =
            new ConfigurationHoldingCoordinator(proxy, gateway, mock(Logger.class));
    private final AtomicReference<ConfigurationHoldingCoordinator.Outcome> outcome = new AtomicReference<>();
    private Runnable tick;
    private Runnable deadline;

    @BeforeEach void setup() {
        when(player.getUniqueId()).thenReturn(id);
        when(player.getUsername()).thenReturn("tester");
        when(player.isActive()).thenReturn(true);
        when(player.getProtocolState()).thenReturn(ProtocolState.CONFIGURATION);
        when(player.getCurrentServer()).thenReturn(Optional.empty());
        when(proxy.getPlayer(id)).thenReturn(Optional.of(player));
        when(proxy.getServer("modded")).thenReturn(Optional.of(target));
        when(target.getServerInfo()).thenReturn(new ServerInfo("modded", new InetSocketAddress("localhost", 25565)));
        when(event.getPlayer()).thenReturn(player);
        when(event.getOriginalServer()).thenReturn(target);
        when(event.getResult()).thenReturn(ServerPreConnectEvent.ServerResult.allowed(target));
        when(gateway.open(player)).thenReturn(new ConfigurationHoldingGateway.Transport(loop, send));
        doAnswer(inv -> { tick = inv.getArgument(0); return periodic; })
                .when(loop).scheduleAtFixedRate(any(Runnable.class), eq(5L), eq(5L), eq(TimeUnit.SECONDS));
        doAnswer(inv -> { deadline = inv.getArgument(0); return timeout; })
                .when(loop).schedule(any(Runnable.class), eq(600L), eq(TimeUnit.SECONDS));
    }

    private ConfigurationHoldingCoordinator.Session start() {
        coordinator.hold(event, 600, enqueue, (s, result) -> outcome.set(result)).execute(continuation);
        return coordinator.find(player);
    }

    private void assertStopped() {
        verify(periodic).cancel(false);
        verify(timeout).cancel(false);
        verify(continuation).resume();
        assertNull(coordinator.find(player));
    }

    @Test void readyResumesExactlyOnceAndStopsKeepAlive() {
        var session = start();
        assertNotNull(session);
        assertTrue(coordinator.isWaiting(player, "modded"));
        verify(enqueue).run();
        verifyNoInteractions(continuation);
        tick.run();
        verify(send).run();
        assertTrue(coordinator.ready(session));
        assertEquals(ConfigurationHoldingCoordinator.Outcome.READY, outcome.get());
        assertStopped();
        tick.run();
        deadline.run();
        assertFalse(coordinator.ready(session));
        verifyNoMoreInteractions(send, continuation);
        verify(event, never()).setResult(any());
    }

    @Test void disconnectCancelsImmediately() {
        var session = start();
        assertTrue(coordinator.disconnect(player));
        assertEquals(ConfigurationHoldingCoordinator.Outcome.DISCONNECTED, outcome.get());
        assertStopped();
        tick.run();
        deadline.run();
        assertFalse(coordinator.ready(session));
        verifyNoInteractions(send);
        verifyNoMoreInteractions(continuation);
    }

    @Test void deadlineDeniesAndDisconnects() {
        start();
        deadline.run();
        assertEquals(ConfigurationHoldingCoordinator.Outcome.CANCELLED, outcome.get());
        assertStopped();
        var result = ArgumentCaptor.forClass(ServerPreConnectEvent.ServerResult.class);
        verify(event).setResult(result.capture());
        assertFalse(result.getValue().isAllowed());
        verify(player).disconnect(any(Component.class));
    }

    @Test void replacedConnectionCannotResumeOldSession() {
        var session = start();
        Player replacement = mock(Player.class);
        when(replacement.getUniqueId()).thenReturn(id);
        when(proxy.getPlayer(id)).thenReturn(Optional.of(replacement));
        assertFalse(coordinator.ready(session));
        assertStopped();
        assertEquals(ConfigurationHoldingCoordinator.Outcome.CANCELLED, outcome.get());
        verify(replacement, never()).disconnect(any(Component.class));
    }

    @Test void gatewayFailureDoesNotEnqueueOrLeaveSuspendedEvent() {
        when(gateway.open(player)).thenThrow(new IllegalStateException("unsupported"));
        assertNull(start());
        verifyNoInteractions(enqueue, loop);
        verify(continuation).resume();
        assertEquals(ConfigurationHoldingCoordinator.Outcome.CANCELLED, outcome.get());
    }

    @Test void shutdownCancelsExistingAndRejectsFurtherWaits() {
        start();
        coordinator.shutdown();
        assertStopped();
        Continuation next = mock(Continuation.class);
        coordinator.hold(event, 600, enqueue, (s, result) -> fail()).execute(next);
        verify(next).resume();
        verify(enqueue, times(1)).run();
    }

    @Test void rejectsNonConfigurationClientBeforeQueueRegistration() {
        when(player.getProtocolState()).thenReturn(ProtocolState.PLAY);
        assertNull(start());
        verifyNoInteractions(gateway, enqueue);
        verify(continuation).resume();
    }

    @Test void replacedBackendRegistrationCannotResumeOldRoute() {
        var session = start();
        var replacement = mock(RegisteredServer.class);
        when(proxy.getServer("modded")).thenReturn(Optional.of(replacement));
        assertFalse(coordinator.ready(session));
        assertStopped();
        assertEquals(ConfigurationHoldingCoordinator.Outcome.CANCELLED, outcome.get());
    }

    @Test void timeoutQueuedOnWorkerCannotRaceIntoSuccessfulResume() {
        var worker = mock(java.util.concurrent.Executor.class);
        var other = new ConfigurationHoldingCoordinator(proxy, gateway, mock(Logger.class), worker);
        other.hold(event, 600, enqueue, (s, result) -> outcome.set(result)).execute(continuation);
        var session = other.find(player);
        deadline.run();
        verify(worker).execute(any(Runnable.class));
        verifyNoInteractions(continuation);
        assertFalse(other.ready(session));
        assertEquals(ConfigurationHoldingCoordinator.Outcome.CANCELLED, outcome.get());
        verify(continuation).resume();
        assertNull(other.find(player));
    }
}
