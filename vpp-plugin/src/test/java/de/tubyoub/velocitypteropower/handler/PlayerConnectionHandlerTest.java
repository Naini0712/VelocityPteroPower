/*
 * This file is part of VelocityPteroPower, licensed under the MIT License.
 */
package de.tubyoub.velocitypteropower.handler;

import com.velocitypowered.api.proxy.ProxyServer;
import de.tubyoub.velocitypteropower.VelocityPteroPower;
import de.tubyoub.velocitypteropower.http.PanelAPIClient;
import de.tubyoub.velocitypteropower.manager.ConfigurationManager;
import de.tubyoub.velocitypteropower.manager.ConfigurationManager.StartupTimeoutPolicy;
import de.tubyoub.velocitypteropower.manager.MessagesManager;
import de.tubyoub.velocitypteropower.model.PteroServerInfo;
import de.tubyoub.velocitypteropower.util.FilteredComponentLogger;
import de.tubyoub.velocitypteropower.util.RateLimitTracker;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Method;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import de.tubyoub.velocitypteropower.service.AdmissionGate;
import de.tubyoub.velocitypteropower.service.PowerCoordinatorSettings;
import java.util.concurrent.CompletableFuture;

class PlayerConnectionHandlerTest {

    private VelocityPteroPower plugin;
    private ProxyServer proxy;
    private ConfigurationManager config;
    private Set<String> starting;
    private Map<String, Set<UUID>> waiting;
    private Map<String, Long> since;
    private Map<String, UUID> initiators;
    private Map<String, UUID> generations;
    private PlayerConnectionHandler handler;
    private Method handleTimeout;

    @BeforeEach
    void setUp() throws Exception {
        plugin = mock(VelocityPteroPower.class);
        proxy = mock(ProxyServer.class);
        config = mock(ConfigurationManager.class);
        starting = ConcurrentHashMap.newKeySet();
        waiting = new ConcurrentHashMap<>();
        since = new ConcurrentHashMap<>();
        initiators = new ConcurrentHashMap<>();
        generations = new ConcurrentHashMap<>();

        when(plugin.getFilteredLogger()).thenReturn(mock(FilteredComponentLogger.class));
        when(plugin.getConfigurationManager()).thenReturn(config);
        when(plugin.getMessagesManager()).thenReturn(mock(MessagesManager.class));
        when(plugin.getApiClient()).thenReturn(mock(PanelAPIClient.class));
        when(plugin.getRateLimitTracker()).thenReturn(mock(RateLimitTracker.class));
        when(plugin.getServerInfoMap()).thenReturn(Map.of(
                "survival", new PteroServerInfo("srv-1", 30, 5, false)));
        when(plugin.getStartingServers()).thenReturn(starting);
        when(plugin.getWaitingPlayers()).thenReturn(waiting);
        when(plugin.getPlayerCooldowns()).thenReturn(new ConcurrentHashMap<>());
        when(plugin.getStartInitiators()).thenReturn(initiators);
        when(plugin.getStartingServersSince()).thenReturn(since);
        when(plugin.getStartingServerGenerations()).thenReturn(generations);
        when(config.resolveStartupTimeout(any())).thenReturn(90);
        when(proxy.getPlayer(any(UUID.class))).thenReturn(Optional.empty());

        handler = new PlayerConnectionHandler(proxy, plugin);
        handleTimeout = PlayerConnectionHandler.class.getDeclaredMethod(
                "handleStartupTimeout", String.class, Set.class);
        handleTimeout.setAccessible(true);
    }

    @Test
    void cancelPolicyClearsTheColdStart() throws Exception {
        when(config.getStartupTimeoutPolicy()).thenReturn(StartupTimeoutPolicy.CANCEL);
        starting.add("survival");
        since.put("survival", 1L);
        Set<UUID> queued = ConcurrentHashMap.newKeySet();
        queued.add(UUID.randomUUID());
        waiting.put("survival", queued);

        handleTimeout.invoke(handler, "survival", queued);

        assertThat(starting).doesNotContain("survival");
        assertThat(since).doesNotContainKey("survival");
        assertThat(queued).isEmpty();
    }

    @Test
    void keepStartingPolicyLeavesTheColdStartInProgress() throws Exception {
        when(config.getStartupTimeoutPolicy()).thenReturn(StartupTimeoutPolicy.KEEP_STARTING);
        starting.add("survival");
        since.put("survival", 1L);
        Set<UUID> queued = ConcurrentHashMap.newKeySet();
        queued.add(UUID.randomUUID());
        waiting.put("survival", queued);

        handleTimeout.invoke(handler, "survival", queued);

        assertThat(starting).contains("survival");
        assertThat(waiting).doesNotContainKey("survival");
        assertThat(queued).isEmpty();
    }

    @Test
    void concurrentStartClaimsOnlyAllowOneInitiator() throws Exception {
        Method claim = PlayerConnectionHandler.class.getDeclaredMethod(
                "claimStartingState", String.class, UUID.class);
        claim.setAccessible(true);
        int contenders = 12;
        ExecutorService pool = Executors.newFixedThreadPool(contenders);
        CountDownLatch ready = new CountDownLatch(contenders);
        CountDownLatch start = new CountDownLatch(1);
        List<Future<Boolean>> results = new ArrayList<>();
        List<UUID> playerIds = new ArrayList<>();
        try {
            for (int i = 0; i < contenders; i++) {
                UUID playerId = UUID.randomUUID();
                playerIds.add(playerId);
                results.add(pool.submit(() -> {
                    ready.countDown();
                    if (!start.await(5, TimeUnit.SECONDS)) {
                        throw new IllegalStateException("start gate timed out");
                    }
                    return (Boolean) claim.invoke(handler, "survival", playerId);
                }));
            }
            assertThat(ready.await(5, TimeUnit.SECONDS)).isTrue();
            start.countDown();
            long winners = 0;
            for (Future<Boolean> result : results) {
                if (result.get(5, TimeUnit.SECONDS)) winners++;
            }
            assertThat(winners).isEqualTo(1);
            assertThat(starting).containsExactly("survival");
            assertThat(since).containsKey("survival");
            assertThat(initiators).containsKey("survival");
            assertThat(playerIds).contains(initiators.get("survival"));
        } finally {
            start.countDown();
            pool.shutdownNow();
        }
    }

    @Test
    void failedStartClaimDoesNotOverwriteExistingMetadata() throws Exception {
        Method claim = PlayerConnectionHandler.class.getDeclaredMethod(
                "claimStartingState", String.class, UUID.class);
        claim.setAccessible(true);
        UUID original = UUID.randomUUID();
        UUID contender = UUID.randomUUID();
        starting.add("survival");
        since.put("survival", 123L);
        initiators.put("survival", original);

        boolean claimed = (Boolean) claim.invoke(handler, "survival", contender);

        assertThat(claimed).isFalse();
        assertThat(since).containsEntry("survival", 123L);
        assertThat(initiators).containsEntry("survival", original);
    }

    @Test
    void reclaimedStartupHasDifferentGeneration() throws Exception {
        Method claim = PlayerConnectionHandler.class.getDeclaredMethod(
                "claimStartingState", String.class, UUID.class);
        Method release = PlayerConnectionHandler.class.getDeclaredMethod(
                "releaseStartingState", String.class);
        claim.setAccessible(true);
        release.setAccessible(true);
        UUID player = UUID.randomUUID();
        assertThat((Boolean) claim.invoke(handler, "survival", player)).isTrue();
        UUID first = generations.get("survival");
        assertThat(first).isNotNull();
        assertThat((Boolean) claim.invoke(handler, "survival", player)).isFalse();
        assertThat(generations).containsEntry("survival", first);
        release.invoke(handler, "survival");
        assertThat(generations).doesNotContainKey("survival");
        assertThat((Boolean) claim.invoke(handler, "survival", player)).isTrue();
        assertThat(generations.get("survival")).isNotNull().isNotEqualTo(first);
    }

    @Test
    void delayedReleaseCannotRemoveReplacementStartup() throws Exception {
        Method claim = PlayerConnectionHandler.class.getDeclaredMethod(
                "claimStartingState", String.class, UUID.class);
        Method release = PlayerConnectionHandler.class.getDeclaredMethod(
                "releaseObservedStartingState", String.class, UUID.class);
        claim.setAccessible(true);
        release.setAccessible(true);
        UUID firstPlayer = UUID.randomUUID();
        UUID nextPlayer = UUID.randomUUID();
        assertThat((Boolean) claim.invoke(handler, "survival", firstPlayer)).isTrue();
        UUID first = generations.get("survival");
        assertThat((Boolean) release.invoke(handler, "survival", first)).isTrue();
        assertThat((Boolean) claim.invoke(handler, "survival", nextPlayer)).isTrue();
        UUID replacement = generations.get("survival");
        Long replacementTime = since.get("survival");

        assertThat((Boolean) release.invoke(handler, "survival", first)).isFalse();
        assertThat(starting).contains("survival");
        assertThat(generations).containsEntry("survival", replacement);
        assertThat(since).containsEntry("survival", replacementTime);
        assertThat(initiators).containsEntry("survival", nextPlayer);
        assertThat((Boolean) release.invoke(handler, "survival", replacement)).isTrue();
        assertThat(starting).doesNotContain("survival");
        assertThat(generations).doesNotContainKey("survival");
        assertThat(since).doesNotContainKey("survival");
        assertThat(initiators).doesNotContainKey("survival");
    }

    private PlayerConnectionHandler coordinatedHandler() {
        return coordinatedHandler(mock(AdmissionGate.class));
    }

    private PlayerConnectionHandler coordinatedHandler(AdmissionGate gate) {
        var settings = mock(de.tubyoub.velocitypteropower.service.PowerCoordinatorSettings.class);
        when(settings.mode()).thenReturn(de.tubyoub.velocitypteropower.service.PowerCoordinatorSettings.Mode.ENABLED);
        return new PlayerConnectionHandler(proxy, plugin,
                gate, settings);
    }

    private com.velocitypowered.api.proxy.Player session(UUID id) {
        var player = mock(com.velocitypowered.api.proxy.Player.class);
        when(player.getUniqueId()).thenReturn(id);
        when(player.isActive()).thenReturn(true);
        return player;
    }

    private void postLogin(PlayerConnectionHandler target, com.velocitypowered.api.proxy.Player player) {
        var event = mock(com.velocitypowered.api.event.connection.PostLoginEvent.class);
        when(event.getPlayer()).thenReturn(player);
        target.onVirtualPostLogin(event);
    }

    private boolean admitted(PlayerConnectionHandler target, com.velocitypowered.api.proxy.Player player) throws Exception {
        Method method = PlayerConnectionHandler.class.getDeclaredMethod(
                "hasVirtualPostLoginAdmission", com.velocitypowered.api.proxy.Player.class);
        method.setAccessible(true);
        return (boolean) method.invoke(target, player);
    }

    @Test
    void coordinatorTracksSessionWithoutVirtualLimbo() throws Exception {
        var target = coordinatedHandler();
        var player = session(UUID.randomUUID());
        when(proxy.getPlayer(player.getUniqueId())).thenReturn(Optional.of(player));
        assertThat(admitted(target, player)).isFalse();
        postLogin(target, player);
        assertThat(admitted(target, player)).isTrue();
        when(player.isActive()).thenReturn(false);
        assertThat(admitted(target, player)).isFalse();
    }

    @Test
    void oldDisconnectDoesNotRemoveReplacementSession() throws Exception {
        var target = coordinatedHandler();
        UUID id = UUID.randomUUID();
        var old = session(id);
        var replacement = session(id);
        when(proxy.getPlayer(id)).thenReturn(Optional.of(old));
        postLogin(target, old);
        assertThat(admitted(target, old)).isTrue();
        when(proxy.getPlayer(id)).thenReturn(Optional.of(replacement));
        postLogin(target, replacement);
        var event = mock(com.velocitypowered.api.event.connection.DisconnectEvent.class);
        when(event.getPlayer()).thenReturn(old);
        target.onVirtualDisconnect(event);
        assertThat(admitted(target, old)).isFalse();
        assertThat(admitted(target, replacement)).isTrue();
        when(event.getPlayer()).thenReturn(replacement);
        target.onVirtualDisconnect(event);
        assertThat(admitted(target, replacement)).isFalse();
    }

    @Test
    void disabledFeaturesDoNotTrackSession() throws Exception {
        var player = session(UUID.randomUUID());
        when(proxy.getPlayer(player.getUniqueId())).thenReturn(Optional.of(player));
        postLogin(handler, player);
        assertThat(admitted(handler, player)).isFalse();
    }

    private void disconnect(PlayerConnectionHandler target, com.velocitypowered.api.proxy.Player player) {
        var event = mock(com.velocitypowered.api.event.connection.DisconnectEvent.class);
        when(event.getPlayer()).thenReturn(player);
        target.onVirtualDisconnect(event);
    }

    @Test
    void disconnectCancelsExactOwnerWithoutWaitingForCleanup() throws Exception {
        var gate = mock(AdmissionGate.class);
        var target = coordinatedHandler(gate);
        var player = session(UUID.randomUUID());
        when(proxy.getPlayer(player.getUniqueId())).thenReturn(Optional.of(player));
        postLogin(target, player);
        var cleanup = new CompletableFuture<Boolean>();
        when(gate.cancel(player.getUniqueId(), player)).thenReturn(cleanup);
        try {
            org.junit.jupiter.api.Assertions.assertTimeoutPreemptively(
                    java.time.Duration.ofSeconds(5), () -> disconnect(target, player));
            verify(gate).cancel(player.getUniqueId(), player);
            assertThat(cleanup.isDone()).isFalse();
            assertThat(admitted(target, player)).isFalse();
        } finally {
            cleanup.complete(true);
        }
    }

    @Test
    void disabledCoordinatorDoesNotCancelOnDisconnect() {
        var gate = mock(AdmissionGate.class);
        var target = new PlayerConnectionHandler(proxy, plugin, gate, PowerCoordinatorSettings.disabled());
        disconnect(target, session(UUID.randomUUID()));
        verifyNoInteractions(gate);
    }

    @Test
    void invalidCoordinatorDoesNotCancelOnDisconnect() {
        var gate = mock(AdmissionGate.class);
        var target = new PlayerConnectionHandler(proxy, plugin, gate, PowerCoordinatorSettings.invalid());
        disconnect(target, session(UUID.randomUUID()));
        verifyNoInteractions(gate);
    }

    @Test
    void staleDisconnectCancelsOnlyOldOwner() throws Exception {
        var gate = mock(AdmissionGate.class);
        var target = coordinatedHandler(gate);
        UUID id = UUID.randomUUID();
        var old = session(id);
        var replacement = session(id);
        postLogin(target, old);
        when(proxy.getPlayer(id)).thenReturn(Optional.of(replacement));
        postLogin(target, replacement);
        when(gate.cancel(id, old)).thenReturn(CompletableFuture.completedFuture(true));
        disconnect(target, old);
        verify(gate).cancel(id, old);
        org.mockito.Mockito.verifyNoMoreInteractions(gate);
        assertThat(admitted(target, replacement)).isTrue();
    }

    private void lateAdmissionAfterSessionEnds(boolean reconnect, boolean disconnectBeforeAcquire) throws Exception {
        var gate = mock(AdmissionGate.class);
        var target = coordinatedHandler(gate);
        UUID id = UUID.randomUUID();
        var player = session(id);
        when(proxy.getPlayer(id)).thenReturn(Optional.of(player));
        postLogin(target, player);
        var server = mock(com.velocitypowered.api.proxy.server.RegisteredServer.class);
        when(server.getServerInfo()).thenReturn(new com.velocitypowered.api.proxy.server.ServerInfo(
                "survival", new java.net.InetSocketAddress("127.0.0.1", 25565)));
        var event = new com.velocitypowered.api.event.player.ServerPreConnectEvent(player, server);
        var pending = new CompletableFuture<AdmissionGate.Result>();
        var cleanup = new CompletableFuture<Boolean>();
        var result = new AdmissionGate.Result(AdmissionGate.Decision.RESERVED,
                mock(de.tubyoub.velocitypteropower.service.AdmissionRegistry.Entry.class));
        when(gate.acquire(any(PowerCoordinatorSettings.class), org.mockito.ArgumentMatchers.eq(id),
                org.mockito.ArgumentMatchers.same(player), org.mockito.ArgumentMatchers.eq("survival")))
                .thenReturn(pending);
        when(gate.cancel(id, player)).thenReturn(CompletableFuture.completedFuture(true));
        when(gate.cancelAttempt(id, player, result)).thenReturn(cleanup);
        var observed = new ArrayList<AdmissionGate.Result>();
        Method prepare = PlayerConnectionHandler.class.getDeclaredMethod("prepareAdmissionEvent",
                com.velocitypowered.api.event.player.ServerPreConnectEvent.class, java.util.function.Consumer.class);
        prepare.setAccessible(true);
        var task = (com.velocitypowered.api.event.EventTask) prepare.invoke(target, event,
                (java.util.function.Consumer<AdmissionGate.Result>) observed::add);
        assertThat(task).isNotNull();
        assertThat(event.getResult().isAllowed()).isFalse();
        var continuation = mock(com.velocitypowered.api.event.Continuation.class);
        if (!disconnectBeforeAcquire) task.execute(continuation);
        disconnect(target, player);
        when(player.isActive()).thenReturn(false);
        when(proxy.getPlayer(id)).thenReturn(Optional.empty());
        if (reconnect) {
            var replacement = session(id);
            when(proxy.getPlayer(id)).thenReturn(Optional.of(replacement));
            postLogin(target, replacement);
            assertThat(admitted(target, replacement)).isTrue();
        }
        if (disconnectBeforeAcquire) task.execute(continuation);
        pending.complete(result);
        verify(gate).cancelAttempt(id, player, result);
        assertThat(observed).isEmpty();
        verifyNoInteractions(continuation);
        cleanup.complete(true);
        verify(continuation).resumeWithException(any(IllegalStateException.class));
        org.mockito.Mockito.verifyNoMoreInteractions(continuation);
        assertThat(event.getResult().isAllowed()).isFalse();
    }

    @Test
    void lateReservationAfterDisconnectIsCancelled() throws Exception {
        lateAdmissionAfterSessionEnds(false, false);
    }

    @Test
    void lateReservationAfterReplacementLoginIsCancelled() throws Exception {
        lateAdmissionAfterSessionEnds(true, false);
    }

    @Test
    void disconnectBeforeTaskExecutionStillCleansLateReservation() throws Exception {
        lateAdmissionAfterSessionEnds(false, true);
    }

    private void checkDispatchClaim(boolean matchingServer, boolean currentReservation,
                                    boolean activeSession, boolean mapped) throws Exception {
        var gate = mock(AdmissionGate.class);
        var settings = mock(PowerCoordinatorSettings.class);
        when(settings.mode()).thenReturn(PowerCoordinatorSettings.Mode.ENABLED);
        var target = new PlayerConnectionHandler(proxy, plugin, gate, settings);
        UUID id = UUID.randomUUID();
        UUID backend = UUID.randomUUID();
        var player = session(id);
        when(proxy.getPlayer(id)).thenReturn(Optional.of(player));
        postLogin(target, player);
        when(player.isActive()).thenReturn(activeSession);
        var server = mock(com.velocitypowered.api.proxy.server.RegisteredServer.class);
        when(server.getServerInfo()).thenReturn(new com.velocitypowered.api.proxy.server.ServerInfo(
                "survival", new java.net.InetSocketAddress("127.0.0.1", 25565)));
        var event = new com.velocitypowered.api.event.player.ServerPreConnectEvent(player, server);
        event.setResult(com.velocitypowered.api.event.player.ServerPreConnectEvent.ServerResult.denied());
        var entry = mock(de.tubyoub.velocitypteropower.service.AdmissionRegistry.Entry.class);
        when(entry.server()).thenReturn(matchingServer ? backend : UUID.randomUUID());
        var result = new AdmissionGate.Result(AdmissionGate.Decision.RESERVED, entry);
        when(settings.serverUuid("survival")).thenReturn(mapped ? Optional.of(backend) : Optional.empty());
        when(gate.isCurrentReservation(id, player, result)).thenReturn(currentReservation);
        var dispatch = mock(AdmissionGate.Dispatch.class);
        when(gate.claimDispatch(id, player, result)).thenReturn(Optional.of(dispatch));
        Method claim = PlayerConnectionHandler.class.getDeclaredMethod("claimAdmissionDispatch",
                com.velocitypowered.api.event.player.ServerPreConnectEvent.class, AdmissionGate.Result.class);
        claim.setAccessible(true);
        var actual = (Optional<?>) claim.invoke(target, event, result);
        if (matchingServer && currentReservation && activeSession && mapped) {
            assertThat(actual.orElseThrow()).isSameAs(dispatch);
            verify(gate).claimDispatch(id, player, result);
        } else {
            assertThat(actual).isEmpty();
            org.mockito.Mockito.verify(gate, org.mockito.Mockito.never())
                    .claimDispatch(any(), any(), any());
        }
        assertThat(event.getResult().isAllowed()).isFalse();
    }

    @Test
    void dispatchClaimAcceptsExactMappedReservation() throws Exception {
        checkDispatchClaim(true, true, true, true);
    }

    @Test
    void dispatchClaimRejectsDifferentBackendUuid() throws Exception {
        checkDispatchClaim(false, true, true, true);
    }

    @Test
    void dispatchClaimRejectsNoncurrentReservation() throws Exception {
        checkDispatchClaim(true, false, true, true);
    }

    @Test
    void dispatchClaimRejectsInactiveSession() throws Exception {
        checkDispatchClaim(true, true, false, true);
    }

    @Test
    void dispatchClaimRejectsUnmappedBackend() throws Exception {
        checkDispatchClaim(true, true, true, false);
    }

    private boolean trackDispatch(PlayerConnectionHandler target,
                                  com.velocitypowered.api.proxy.Player player,
                                  String server, AdmissionGate.Dispatch claim) throws Exception {
        Method method = PlayerConnectionHandler.class.getDeclaredMethod(
                "trackCoordinatedDispatch", com.velocitypowered.api.proxy.Player.class,
                String.class, AdmissionGate.Dispatch.class);
        method.setAccessible(true);
        return (boolean) method.invoke(target, player, server, claim);
    }

    private void confirmDispatch(PlayerConnectionHandler target,
                                 com.velocitypowered.api.proxy.Player player,
                                 String server) throws Exception {
        Method method = PlayerConnectionHandler.class.getDeclaredMethod(
                "confirmCoordinatedDispatch", com.velocitypowered.api.proxy.Player.class, String.class);
        method.setAccessible(true);
        method.invoke(target, player, server);
    }

    @Test
    void confirmedBackendJoinFinishesExactDispatchOnce() throws Exception {
        var target = coordinatedHandler();
        var player = session(UUID.randomUUID());
        when(proxy.getPlayer(player.getUniqueId())).thenReturn(Optional.of(player));
        postLogin(target, player);
        var claim = mock(AdmissionGate.Dispatch.class);
        when(claim.finish()).thenReturn(CompletableFuture.completedFuture(true));
        assertThat(trackDispatch(target, player, "survival", claim)).isTrue();
        assertThat(trackDispatch(target, player, "survival", claim)).isFalse();
        confirmDispatch(target, player, "survival");
        confirmDispatch(target, player, "survival");
        verify(claim).finish();
    }

    @Test
    void differentBackendCannotFinishDispatch() throws Exception {
        var target = coordinatedHandler();
        var player = session(UUID.randomUUID());
        when(proxy.getPlayer(player.getUniqueId())).thenReturn(Optional.of(player));
        postLogin(target, player);
        var claim = mock(AdmissionGate.Dispatch.class);
        when(claim.finish()).thenReturn(CompletableFuture.completedFuture(true));
        assertThat(trackDispatch(target, player, "survival", claim)).isTrue();
        confirmDispatch(target, player, "lobby");
        verifyNoInteractions(claim);
        confirmDispatch(target, player, "survival");
        verify(claim).finish();
    }

    @Test
    void replacementSessionCannotFinishOldDispatch() throws Exception {
        var target = coordinatedHandler();
        UUID id = UUID.randomUUID();
        var old = session(id);
        var replacement = session(id);
        when(proxy.getPlayer(id)).thenReturn(Optional.of(old));
        postLogin(target, old);
        var claim = mock(AdmissionGate.Dispatch.class);
        when(claim.finish()).thenReturn(CompletableFuture.completedFuture(true));
        assertThat(trackDispatch(target, old, "survival", claim)).isTrue();
        when(proxy.getPlayer(id)).thenReturn(Optional.of(replacement));
        postLogin(target, replacement);
        confirmDispatch(target, old, "survival");
        confirmDispatch(target, replacement, "survival");
        verifyNoInteractions(claim);
        assertThat(trackDispatch(target, replacement, "survival", mock(AdmissionGate.Dispatch.class))).isFalse();
    }

    @Test
    void failedReleaseDoesNotTriggerDuplicateFinish() throws Exception {
        var target = coordinatedHandler();
        var player = session(UUID.randomUUID());
        when(proxy.getPlayer(player.getUniqueId())).thenReturn(Optional.of(player));
        postLogin(target, player);
        var claim = mock(AdmissionGate.Dispatch.class);
        when(claim.finish()).thenReturn(CompletableFuture.completedFuture(false));
        assertThat(trackDispatch(target, player, "survival", claim)).isTrue();
        confirmDispatch(target, player, "survival");
        confirmDispatch(target, player, "survival");
        verify(claim).finish();
    }

    private boolean trackOrFinish(PlayerConnectionHandler target,
                                  com.velocitypowered.api.proxy.Player player,
                                  AdmissionGate.Dispatch claim) throws Exception {
        Method method = PlayerConnectionHandler.class.getDeclaredMethod(
                "trackOrFinishUndispatched", com.velocitypowered.api.proxy.Player.class,
                String.class, AdmissionGate.Dispatch.class);
        method.setAccessible(true);
        return (boolean) method.invoke(target, player, "survival", claim);
    }

    @Test
    void registeredDispatchIsNotReleasedBeforeJoin() throws Exception {
        var target = coordinatedHandler();
        var player = session(UUID.randomUUID());
        when(proxy.getPlayer(player.getUniqueId())).thenReturn(Optional.of(player));
        postLogin(target, player);
        var claim = mock(AdmissionGate.Dispatch.class);
        assertThat(trackOrFinish(target, player, claim)).isTrue();
        verifyNoInteractions(claim);
    }

    @Test
    void duplicateDispatchRegistrationReleasesOnlyNewClaim() throws Exception {
        var target = coordinatedHandler();
        var player = session(UUID.randomUUID());
        when(proxy.getPlayer(player.getUniqueId())).thenReturn(Optional.of(player));
        postLogin(target, player);
        var existing = mock(AdmissionGate.Dispatch.class);
        var rejected = mock(AdmissionGate.Dispatch.class);
        when(rejected.finish()).thenReturn(CompletableFuture.completedFuture(true));
        assertThat(trackOrFinish(target, player, existing)).isTrue();
        assertThat(trackOrFinish(target, player, rejected)).isFalse();
        verifyNoInteractions(existing);
        verify(rejected).finish();
    }

    @Test
    void disconnectedSessionCannotRetainNewDispatch() throws Exception {
        var target = coordinatedHandler();
        var player = session(UUID.randomUUID());
        when(proxy.getPlayer(player.getUniqueId())).thenReturn(Optional.of(player));
        postLogin(target, player);
        when(player.isActive()).thenReturn(false);
        var claim = mock(AdmissionGate.Dispatch.class);
        when(claim.finish()).thenReturn(CompletableFuture.completedFuture(true));
        assertThat(trackOrFinish(target, player, claim)).isFalse();
        verify(claim).finish();
    }

    @Test
    void failedUndispatchedReleaseIsNotRetriedImplicitly() throws Exception {
        var target = coordinatedHandler();
        var player = session(UUID.randomUUID());
        when(proxy.getPlayer(player.getUniqueId())).thenReturn(Optional.of(player));
        postLogin(target, player);
        when(player.isActive()).thenReturn(false);
        var claim = mock(AdmissionGate.Dispatch.class);
        when(claim.finish()).thenReturn(CompletableFuture.completedFuture(false));
        assertThat(trackOrFinish(target, player, claim)).isFalse();
        verify(claim).finish();
    }

    private AdmissionGate.Dispatch claimAndTrack(PlayerConnectionHandler target,
            com.velocitypowered.api.event.player.ServerPreConnectEvent event,
            AdmissionGate.Result result) throws Exception {
        Method method = PlayerConnectionHandler.class.getDeclaredMethod(
                "claimAndTrackAdmissionDispatch",
                com.velocitypowered.api.event.player.ServerPreConnectEvent.class,
                AdmissionGate.Result.class);
        method.setAccessible(true);
        return (AdmissionGate.Dispatch) method.invoke(target, event, result);
    }

    @Test
    void validAdmissionIsClaimedAndTrackedWithoutAuthorizingConnection() throws Exception {
        var gate = mock(AdmissionGate.class);
        var settings = mock(PowerCoordinatorSettings.class);
        when(settings.mode()).thenReturn(PowerCoordinatorSettings.Mode.ENABLED);
        var target = new PlayerConnectionHandler(proxy, plugin, gate, settings);
        var player = session(UUID.randomUUID());
        when(proxy.getPlayer(player.getUniqueId())).thenReturn(Optional.of(player));
        postLogin(target, player);
        UUID backend = UUID.randomUUID();
        var server = mock(com.velocitypowered.api.proxy.server.RegisteredServer.class);
        when(server.getServerInfo()).thenReturn(new com.velocitypowered.api.proxy.server.ServerInfo(
                "survival", new java.net.InetSocketAddress("127.0.0.1", 25565)));
        var event = new com.velocitypowered.api.event.player.ServerPreConnectEvent(player, server);
        event.setResult(com.velocitypowered.api.event.player.ServerPreConnectEvent.ServerResult.denied());
        var entry = mock(de.tubyoub.velocitypteropower.service.AdmissionRegistry.Entry.class);
        when(entry.server()).thenReturn(backend);
        var result = new AdmissionGate.Result(AdmissionGate.Decision.RESERVED, entry);
        when(settings.serverUuid("survival")).thenReturn(Optional.of(backend));
        when(gate.isCurrentReservation(player.getUniqueId(), player, result)).thenReturn(true);
        var claim = mock(AdmissionGate.Dispatch.class);
        when(gate.claimDispatch(player.getUniqueId(), player, result)).thenReturn(Optional.of(claim));
        assertThat(claimAndTrack(target, event, result)).isSameAs(claim);
        verifyNoInteractions(claim);
        assertThat(event.getResult().isAllowed()).isFalse();
    }

    @Test
    void invalidAdmissionCannotBeClaimedOrTracked() throws Exception {
        var gate = mock(AdmissionGate.class);
        var settings = mock(PowerCoordinatorSettings.class);
        when(settings.mode()).thenReturn(PowerCoordinatorSettings.Mode.ENABLED);
        var target = new PlayerConnectionHandler(proxy, plugin, gate, settings);
        var player = session(UUID.randomUUID());
        when(proxy.getPlayer(player.getUniqueId())).thenReturn(Optional.of(player));
        postLogin(target, player);
        var server = mock(com.velocitypowered.api.proxy.server.RegisteredServer.class);
        when(server.getServerInfo()).thenReturn(new com.velocitypowered.api.proxy.server.ServerInfo(
                "survival", new java.net.InetSocketAddress("127.0.0.1", 25565)));
        var event = new com.velocitypowered.api.event.player.ServerPreConnectEvent(player, server);
        event.setResult(com.velocitypowered.api.event.player.ServerPreConnectEvent.ServerResult.denied());
        var result = new AdmissionGate.Result(AdmissionGate.Decision.DENIED, null);
        org.junit.jupiter.api.Assertions.assertThrows(java.lang.reflect.InvocationTargetException.class,
                () -> claimAndTrack(target, event, result));
        org.mockito.Mockito.verify(gate, org.mockito.Mockito.never()).claimDispatch(any(), any(), any());
        assertThat(event.getResult().isAllowed()).isFalse();
    }

    @Test
    void enabledCoordinatorPreConnectRemainsDeniedWithoutAdmissionSideEffects() {
        var gate = mock(AdmissionGate.class);
        var settings = mock(PowerCoordinatorSettings.class);
        when(settings.mode()).thenReturn(PowerCoordinatorSettings.Mode.ENABLED);
        var target = new PlayerConnectionHandler(proxy, plugin, gate, settings);
        var player = session(UUID.randomUUID());
        var server = mock(com.velocitypowered.api.proxy.server.RegisteredServer.class);
        when(server.getServerInfo()).thenReturn(new com.velocitypowered.api.proxy.server.ServerInfo(
                "survival", new java.net.InetSocketAddress("127.0.0.1", 25565)));
        var event = new com.velocitypowered.api.event.player.ServerPreConnectEvent(player, server);
        assertThat(target.onServerPreConnectEvent(event)).isNull();
        assertThat(event.getResult().isAllowed()).isFalse();
        verifyNoInteractions(gate);
    }

    @Test
    void invalidCoordinatorPreConnectRemainsDeniedWithoutAdmissionSideEffects() {
        var gate = mock(AdmissionGate.class);
        var settings = mock(PowerCoordinatorSettings.class);
        when(settings.mode()).thenReturn(PowerCoordinatorSettings.Mode.INVALID);
        var target = new PlayerConnectionHandler(proxy, plugin, gate, settings);
        var player = session(UUID.randomUUID());
        var server = mock(com.velocitypowered.api.proxy.server.RegisteredServer.class);
        when(server.getServerInfo()).thenReturn(new com.velocitypowered.api.proxy.server.ServerInfo(
                "survival", new java.net.InetSocketAddress("127.0.0.1", 25565)));
        var event = new com.velocitypowered.api.event.player.ServerPreConnectEvent(player, server);
        assertThat(target.onServerPreConnectEvent(event)).isNull();
        assertThat(event.getResult().isAllowed()).isFalse();
        verifyNoInteractions(gate);
    }

    private boolean settleUnstarted(PlayerConnectionHandler target,
                                    com.velocitypowered.api.proxy.Player player,
                                    String backend) throws Exception {
        Method method = PlayerConnectionHandler.class.getDeclaredMethod(
                "settleUnstartedCoordinatedDispatch",
                com.velocitypowered.api.proxy.Player.class, String.class);
        method.setAccessible(true);
        return (boolean) method.invoke(target, player, backend);
    }

    @Test
    void unstartedDispatchCanBeSettledOnlyOnce() throws Exception {
        var target = coordinatedHandler();
        var player = session(UUID.randomUUID());
        when(proxy.getPlayer(player.getUniqueId())).thenReturn(Optional.of(player));
        postLogin(target, player);
        var claim = mock(AdmissionGate.Dispatch.class);
        when(claim.finish()).thenReturn(CompletableFuture.completedFuture(true));
        assertThat(trackDispatch(target, player, "survival", claim)).isTrue();
        assertThat(settleUnstarted(target, player, "survival")).isTrue();
        assertThat(settleUnstarted(target, player, "survival")).isFalse();
        verify(claim).finish();
    }

    @Test
    void wrongBackendCannotSettleUnstartedDispatch() throws Exception {
        var target = coordinatedHandler();
        var player = session(UUID.randomUUID());
        when(proxy.getPlayer(player.getUniqueId())).thenReturn(Optional.of(player));
        postLogin(target, player);
        var claim = mock(AdmissionGate.Dispatch.class);
        when(claim.finish()).thenReturn(CompletableFuture.completedFuture(true));
        assertThat(trackDispatch(target, player, "survival", claim)).isTrue();
        assertThat(settleUnstarted(target, player, "lobby")).isFalse();
        verifyNoInteractions(claim);
        assertThat(settleUnstarted(target, player, "survival")).isTrue();
        verify(claim).finish();
    }

    @Test
    void replacementSessionCannotSettleOriginalDispatch() throws Exception {
        var target = coordinatedHandler();
        UUID id = UUID.randomUUID();
        var original = session(id);
        var replacement = session(id);
        when(proxy.getPlayer(id)).thenReturn(Optional.of(original));
        postLogin(target, original);
        var claim = mock(AdmissionGate.Dispatch.class);
        when(claim.finish()).thenReturn(CompletableFuture.completedFuture(true));
        assertThat(trackDispatch(target, original, "survival", claim)).isTrue();
        when(proxy.getPlayer(id)).thenReturn(Optional.of(replacement));
        postLogin(target, replacement);
        assertThat(settleUnstarted(target, replacement, "survival")).isFalse();
        verifyNoInteractions(claim);
        // Only the original owner can settle a dispatch known not to have started.
        assertThat(settleUnstarted(target, original, "survival")).isTrue();
        verify(claim).finish();
    }

    private boolean markStarted(PlayerConnectionHandler target,
                                com.velocitypowered.api.proxy.Player player,
                                String backend) throws Exception {
        Method method = PlayerConnectionHandler.class.getDeclaredMethod(
                "markCoordinatedDispatchStarted",
                com.velocitypowered.api.proxy.Player.class, String.class);
        method.setAccessible(true);
        return (boolean) method.invoke(target, player, backend);
    }

    @Test
    void startedDispatchCannotBeSettledAsUnstarted() throws Exception {
        var target = coordinatedHandler();
        var player = session(UUID.randomUUID());
        when(proxy.getPlayer(player.getUniqueId())).thenReturn(Optional.of(player));
        postLogin(target, player);
        var claim = mock(AdmissionGate.Dispatch.class);
        assertThat(trackDispatch(target, player, "survival", claim)).isTrue();
        assertThat(markStarted(target, player, "survival")).isTrue();
        assertThat(markStarted(target, player, "survival")).isFalse();
        assertThat(settleUnstarted(target, player, "survival")).isFalse();
        verifyNoInteractions(claim);
    }

    @Test
    void settledDispatchCannotBeStartedLater() throws Exception {
        var target = coordinatedHandler();
        var player = session(UUID.randomUUID());
        when(proxy.getPlayer(player.getUniqueId())).thenReturn(Optional.of(player));
        postLogin(target, player);
        var claim = mock(AdmissionGate.Dispatch.class);
        when(claim.finish()).thenReturn(CompletableFuture.completedFuture(true));
        assertThat(trackDispatch(target, player, "survival", claim)).isTrue();
        assertThat(settleUnstarted(target, player, "survival")).isTrue();
        assertThat(markStarted(target, player, "survival")).isFalse();
        verify(claim).finish();
    }

    @Test
    void wrongBackendCannotMarkDispatchStarted() throws Exception {
        var target = coordinatedHandler();
        var player = session(UUID.randomUUID());
        when(proxy.getPlayer(player.getUniqueId())).thenReturn(Optional.of(player));
        postLogin(target, player);
        var claim = mock(AdmissionGate.Dispatch.class);
        assertThat(trackDispatch(target, player, "survival", claim)).isTrue();
        assertThat(markStarted(target, player, "lobby")).isFalse();
        assertThat(settleUnstarted(target, player, "survival")).isTrue();
    }

    @Test
    void replacedSessionCannotStartOriginalDispatch() throws Exception {
        var target = coordinatedHandler();
        UUID id = UUID.randomUUID();
        var original = session(id);
        var replacement = session(id);
        when(proxy.getPlayer(id)).thenReturn(Optional.of(original));
        postLogin(target, original);
        var claim = mock(AdmissionGate.Dispatch.class);
        when(claim.finish()).thenReturn(CompletableFuture.completedFuture(true));
        assertThat(trackDispatch(target, original, "survival", claim)).isTrue();
        when(proxy.getPlayer(id)).thenReturn(Optional.of(replacement));
        postLogin(target, replacement);
        assertThat(markStarted(target, original, "survival")).isFalse();
        assertThat(markStarted(target, replacement, "survival")).isFalse();
        assertThat(settleUnstarted(target, original, "survival")).isTrue();
        verify(claim).finish();
    }

    private boolean authorizeStart(PlayerConnectionHandler target,
                                   com.velocitypowered.api.proxy.Player player,
                                   com.velocitypowered.api.proxy.server.RegisteredServer backend)
            throws Exception {
        Method method = PlayerConnectionHandler.class.getDeclaredMethod(
                "authorizeTrackedConnectionStart",
                com.velocitypowered.api.proxy.Player.class,
                com.velocitypowered.api.proxy.server.RegisteredServer.class);
        method.setAccessible(true);
        return (boolean) method.invoke(target, player, backend);
    }

    private com.velocitypowered.api.proxy.server.RegisteredServer registeredBackend() {
        var backend = mock(com.velocitypowered.api.proxy.server.RegisteredServer.class);
        when(backend.getServerInfo()).thenReturn(
                new com.velocitypowered.api.proxy.server.ServerInfo(
                        "survival", new java.net.InetSocketAddress("127.0.0.1", 25565)));
        return backend;
    }

    @Test
    void exactRegisteredBackendAuthorizesOnlyOneConnectionStart() throws Exception {
        var target = coordinatedHandler();
        var player = session(UUID.randomUUID());
        when(proxy.getPlayer(player.getUniqueId())).thenReturn(Optional.of(player));
        postLogin(target, player);
        var backend = registeredBackend();
        when(proxy.getServer("survival")).thenReturn(Optional.of(backend));
        var claim = mock(AdmissionGate.Dispatch.class);
        assertThat(trackDispatch(target, player, "survival", claim)).isTrue();
        assertThat(authorizeStart(target, player, backend)).isTrue();
        assertThat(authorizeStart(target, player, backend)).isFalse();
        assertThat(settleUnstarted(target, player, "survival")).isFalse();
        verifyNoInteractions(claim);
    }

    @Test
    void unregisteredBackendCannotAuthorizeConnectionStart() throws Exception {
        var target = coordinatedHandler();
        var player = session(UUID.randomUUID());
        when(proxy.getPlayer(player.getUniqueId())).thenReturn(Optional.of(player));
        postLogin(target, player);
        var backend = registeredBackend();
        var other = registeredBackend();
        when(proxy.getServer("survival")).thenReturn(Optional.of(other));
        var claim = mock(AdmissionGate.Dispatch.class);
        when(claim.finish()).thenReturn(CompletableFuture.completedFuture(true));
        assertThat(trackDispatch(target, player, "survival", claim)).isTrue();
        assertThat(authorizeStart(target, player, backend)).isFalse();
        assertThat(settleUnstarted(target, player, "survival")).isTrue();
        verify(claim).finish();
    }

    @Test
    void inactiveSessionCannotAuthorizeConnectionStart() throws Exception {
        var target = coordinatedHandler();
        var player = session(UUID.randomUUID());
        when(proxy.getPlayer(player.getUniqueId())).thenReturn(Optional.of(player));
        postLogin(target, player);
        var backend = registeredBackend();
        when(proxy.getServer("survival")).thenReturn(Optional.of(backend));
        var claim = mock(AdmissionGate.Dispatch.class);
        when(claim.finish()).thenReturn(CompletableFuture.completedFuture(true));
        assertThat(trackDispatch(target, player, "survival", claim)).isTrue();
        when(player.isActive()).thenReturn(false);
        assertThat(authorizeStart(target, player, backend)).isFalse();
        assertThat(settleUnstarted(target, player, "survival")).isTrue();
        verify(claim).finish();
    }

    @Test
    void noTrackedDispatchCannotAuthorizeConnectionStart() throws Exception {
        var target = coordinatedHandler();
        var player = session(UUID.randomUUID());
        when(proxy.getPlayer(player.getUniqueId())).thenReturn(Optional.of(player));
        postLogin(target, player);
        var backend = registeredBackend();
        when(proxy.getServer("survival")).thenReturn(Optional.of(backend));
        assertThat(authorizeStart(target, player, backend)).isFalse();
    }

    private boolean settleFailed(PlayerConnectionHandler target,
                                 com.velocitypowered.api.proxy.Player player,
                                 String backend) throws Exception {
        Method method = PlayerConnectionHandler.class.getDeclaredMethod(
                "settleDefinitivelyFailedCoordinatedDispatch",
                com.velocitypowered.api.proxy.Player.class, String.class);
        method.setAccessible(true);
        return (boolean) method.invoke(target, player, backend);
    }

    @Test
    void definitivelyFailedStartedDispatchIsSettledOnlyOnce() throws Exception {
        var target = coordinatedHandler();
        var player = session(UUID.randomUUID());
        when(proxy.getPlayer(player.getUniqueId())).thenReturn(Optional.of(player));
        postLogin(target, player);
        var claim = mock(AdmissionGate.Dispatch.class);
        when(claim.finish()).thenReturn(CompletableFuture.completedFuture(true));
        assertThat(trackDispatch(target, player, "survival", claim)).isTrue();
        assertThat(markStarted(target, player, "survival")).isTrue();
        assertThat(settleFailed(target, player, "survival")).isTrue();
        assertThat(settleFailed(target, player, "survival")).isFalse();
        verify(claim).finish();
    }

    @Test
    void unstartedDispatchCannotBeSettledAsFailedConnection() throws Exception {
        var target = coordinatedHandler();
        var player = session(UUID.randomUUID());
        when(proxy.getPlayer(player.getUniqueId())).thenReturn(Optional.of(player));
        postLogin(target, player);
        var claim = mock(AdmissionGate.Dispatch.class);
        when(claim.finish()).thenReturn(CompletableFuture.completedFuture(true));
        assertThat(trackDispatch(target, player, "survival", claim)).isTrue();
        assertThat(settleFailed(target, player, "survival")).isFalse();
        verifyNoInteractions(claim);
        assertThat(settleUnstarted(target, player, "survival")).isTrue();
        verify(claim).finish();
    }

    @Test
    void replacementSessionCannotSettleFailedOriginalDispatch() throws Exception {
        var target = coordinatedHandler();
        UUID id = UUID.randomUUID();
        var original = session(id);
        var replacement = session(id);
        when(proxy.getPlayer(id)).thenReturn(Optional.of(original));
        postLogin(target, original);
        var claim = mock(AdmissionGate.Dispatch.class);
        when(claim.finish()).thenReturn(CompletableFuture.completedFuture(true));
        assertThat(trackDispatch(target, original, "survival", claim)).isTrue();
        assertThat(markStarted(target, original, "survival")).isTrue();
        when(proxy.getPlayer(id)).thenReturn(Optional.of(replacement));
        postLogin(target, replacement);
        assertThat(settleFailed(target, replacement, "survival")).isFalse();
        verifyNoInteractions(claim);
        assertThat(settleFailed(target, original, "survival")).isTrue();
        verify(claim).finish();
    }

    @Test
    void wrongBackendCannotSettleFailedStartedDispatch() throws Exception {
        var target = coordinatedHandler();
        var player = session(UUID.randomUUID());
        when(proxy.getPlayer(player.getUniqueId())).thenReturn(Optional.of(player));
        postLogin(target, player);
        var claim = mock(AdmissionGate.Dispatch.class);
        when(claim.finish()).thenReturn(CompletableFuture.completedFuture(true));
        assertThat(trackDispatch(target, player, "survival", claim)).isTrue();
        assertThat(markStarted(target, player, "survival")).isTrue();
        assertThat(settleFailed(target, player, "lobby")).isFalse();
        verifyNoInteractions(claim);
        assertThat(settleFailed(target, player, "survival")).isTrue();
        verify(claim).finish();
    }

    private boolean observeOutcome(PlayerConnectionHandler target,
                                   com.velocitypowered.api.proxy.Player player,
                                   String backend,
                                   com.velocitypowered.api.proxy.ConnectionRequestBuilder.Result result,
                                   Throwable failure) throws Exception {
        Method method = PlayerConnectionHandler.class.getDeclaredMethod(
                "observeCoordinatedConnectionOutcome",
                com.velocitypowered.api.proxy.Player.class, String.class,
                com.velocitypowered.api.proxy.ConnectionRequestBuilder.Result.class,
                Throwable.class);
        method.setAccessible(true);
        return (boolean) method.invoke(target, player, backend, result, failure);
    }

    @Test
    void exceptionCallbackKeepsStartedDispatchReserved() throws Exception {
        var target = coordinatedHandler();
        var player = session(UUID.randomUUID());
        when(proxy.getPlayer(player.getUniqueId())).thenReturn(Optional.of(player));
        postLogin(target, player);
        var claim = mock(AdmissionGate.Dispatch.class);
        assertThat(trackDispatch(target, player, "survival", claim)).isTrue();
        assertThat(markStarted(target, player, "survival")).isTrue();
        assertThat(observeOutcome(target, player, "survival", null,
                new IllegalStateException("connection unknown"))).isTrue();
        assertThat(settleUnstarted(target, player, "survival")).isFalse();
        verifyNoInteractions(claim);
    }

    @Test
    void nullCallbackKeepsStartedDispatchReserved() throws Exception {
        var target = coordinatedHandler();
        var player = session(UUID.randomUUID());
        when(proxy.getPlayer(player.getUniqueId())).thenReturn(Optional.of(player));
        postLogin(target, player);
        var claim = mock(AdmissionGate.Dispatch.class);
        assertThat(trackDispatch(target, player, "survival", claim)).isTrue();
        assertThat(markStarted(target, player, "survival")).isTrue();
        assertThat(observeOutcome(target, player, "survival", null, null)).isTrue();
        verifyNoInteractions(claim);
    }

    @Test
    void callbackFromReplacementSessionCannotTouchOriginalDispatch() throws Exception {
        var target = coordinatedHandler();
        UUID id = UUID.randomUUID();
        var original = session(id);
        var replacement = session(id);
        when(proxy.getPlayer(id)).thenReturn(Optional.of(original));
        postLogin(target, original);
        var claim = mock(AdmissionGate.Dispatch.class);
        assertThat(trackDispatch(target, original, "survival", claim)).isTrue();
        assertThat(markStarted(target, original, "survival")).isTrue();
        assertThat(observeOutcome(target, replacement, "survival", null, null)).isFalse();
        assertThat(observeOutcome(target, original, "lobby", null, null)).isFalse();
        verifyNoInteractions(claim);
    }

    @Test
    void callbackCannotObserveUnstartedDispatch() throws Exception {
        var target = coordinatedHandler();
        var player = session(UUID.randomUUID());
        when(proxy.getPlayer(player.getUniqueId())).thenReturn(Optional.of(player));
        postLogin(target, player);
        var claim = mock(AdmissionGate.Dispatch.class);
        when(claim.finish()).thenReturn(CompletableFuture.completedFuture(true));
        assertThat(trackDispatch(target, player, "survival", claim)).isTrue();
        assertThat(observeOutcome(target, player, "survival", null, null)).isFalse();
        assertThat(settleUnstarted(target, player, "survival")).isTrue();
        verify(claim).finish();
    }

    @Test
    void failedStatusCallbackDoesNotReleaseTrackedAdmission() throws Exception {
        var target = coordinatedHandler();
        var player = session(UUID.randomUUID());
        when(proxy.getPlayer(player.getUniqueId())).thenReturn(Optional.of(player));
        postLogin(target, player);
        var claim = mock(AdmissionGate.Dispatch.class);
        assertThat(trackDispatch(target, player, "survival", claim)).isTrue();
        assertThat(markStarted(target, player, "survival")).isTrue();
        var result = mock(com.velocitypowered.api.proxy.ConnectionRequestBuilder.Result.class);
        when(result.getStatus()).thenReturn(
                com.velocitypowered.api.proxy.ConnectionRequestBuilder.Status.CONNECTION_CANCELLED);
        assertThat(observeOutcome(target, player, "survival", result, null)).isTrue();
        assertThat(settleUnstarted(target, player, "survival")).isFalse();
        verifyNoInteractions(claim);
    }

    @Test
    void successCallbackDoesNotPrematurelyReleaseTrackedAdmission() throws Exception {
        var target = coordinatedHandler();
        var player = session(UUID.randomUUID());
        when(proxy.getPlayer(player.getUniqueId())).thenReturn(Optional.of(player));
        postLogin(target, player);
        var claim = mock(AdmissionGate.Dispatch.class);
        when(claim.finish()).thenReturn(CompletableFuture.completedFuture(true));
        assertThat(trackDispatch(target, player, "survival", claim)).isTrue();
        assertThat(markStarted(target, player, "survival")).isTrue();
        var result = mock(com.velocitypowered.api.proxy.ConnectionRequestBuilder.Result.class);
        when(result.getStatus()).thenReturn(
                com.velocitypowered.api.proxy.ConnectionRequestBuilder.Status.SUCCESS);
        assertThat(observeOutcome(target, player, "survival", result, null)).isTrue();
        verifyNoInteractions(claim);
        confirmDispatch(target, player, "survival");
        verify(claim).finish();
    }
}
