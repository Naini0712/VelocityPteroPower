package de.tubyoub.velocitypteropower.handler;

import com.velocitypowered.api.event.Subscribe;
import com.velocitypowered.api.event.EventTask;
import com.velocitypowered.api.event.player.ServerPreConnectEvent;
import com.velocitypowered.api.event.connection.PostLoginEvent;
import com.velocitypowered.api.event.connection.DisconnectEvent;
import com.velocitypowered.api.network.ProtocolState;
import com.velocitypowered.api.network.ProtocolVersion;
import com.velocitypowered.api.proxy.Player;
import com.velocitypowered.api.proxy.ProxyServer;
import com.velocitypowered.api.proxy.ConnectionRequestBuilder;
import com.velocitypowered.api.proxy.server.RegisteredServer;
import de.tubyoub.velocitypteropower.VelocityPteroPower;
import de.tubyoub.velocitypteropower.http.PanelAPIClient;
import de.tubyoub.velocitypteropower.http.PowerSignal;
import de.tubyoub.velocitypteropower.manager.ConfigurationManager;
import de.tubyoub.velocitypteropower.manager.MessageKey;
import de.tubyoub.velocitypteropower.manager.MessagesManager;
import de.tubyoub.velocitypteropower.model.PteroServerInfo;
import de.tubyoub.velocitypteropower.service.LimboReason;
import de.tubyoub.velocitypteropower.service.AdmissionEventTask;
import de.tubyoub.velocitypteropower.service.AdmissionGate;
import de.tubyoub.velocitypteropower.service.ConfigurationHoldingCoordinator;
import de.tubyoub.velocitypteropower.service.ConfigurationHoldingGateway;
import de.tubyoub.velocitypteropower.manager.ConfigurationManager.InitialHoldingMode;
import de.tubyoub.velocitypteropower.util.RateLimitTracker;
import net.kyori.adventure.text.Component;
import net.kyori.adventure.text.logger.slf4j.ComponentLogger;
import net.kyori.adventure.text.serializer.plain.PlainTextComponentSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import de.tubyoub.vpp.api.VPPApiProvider;
import de.tubyoub.vpp.api.event.PlayerPreConnectEvent;
import de.tubyoub.vpp.api.event.PlayerPreServerSwitchEvent;
import de.tubyoub.vpp.api.routing.PlayerRouteContext;

import java.util.HashSet;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

public class PlayerConnectionHandler {

    private static final Logger log = LoggerFactory.getLogger(PlayerConnectionHandler.class);
  private static final int MAX_CONNECT_RETRIES = 5;
  private static final long CONNECT_RETRY_DELAY_SECONDS = 2;

  private static final class PendingConnect {
    final String serverName;
    final Player owner;
    int retryCount;
    volatile boolean cancelled;
    volatile boolean transferRequested;
    final long transferStartedAt;
    int softRequeueCount;
    final boolean fromStartupWait;

    PendingConnect(Player owner, String serverName, boolean fromStartupWait) {
      this.owner = owner;
      this.serverName = serverName;
      this.fromStartupWait = fromStartupWait;
      this.transferStartedAt = System.currentTimeMillis();
    }
  }

  private final ProxyServer proxyServer;
  private final VelocityPteroPower plugin;
  private final ComponentLogger logger;
  private final ConfigurationManager configurationManager;
  private final de.tubyoub.velocitypteropower.service.PowerCoordinatorSettings startupPowerSettings;
  private final de.tubyoub.velocitypteropower.service.AdmissionGate admissionGate;
  private final MessagesManager messagesManager;
  private final PanelAPIClient apiClient;
  private final RateLimitTracker rateLimitTracker;

  private final Map<String, PteroServerInfo> serverInfoMap;
  private final Set<String> startingServers;
  private final Map<String, Set<UUID>> waitingPlayers;
  private final Map<UUID, Long> playerCooldowns;
  private final Map<String, UUID> startInitiators;
  private final Map<UUID, PendingConnect> pendingConnects = new ConcurrentHashMap<>();
  /** Soft-requeue attempts carried across the PendingConnect that each requeue replaces. */
  private final Map<UUID, Integer> softRequeueAttempts = new ConcurrentHashMap<>();
  private final Set<String> activeStartupWatchers = ConcurrentHashMap.newKeySet();
  private final Map<String, Long> startupWatcherDeadlines = new ConcurrentHashMap<>();
  private final Set<String> settlingServers = ConcurrentHashMap.newKeySet();
  /** Servers someone actually joined since their last cold start (idleStartShutdownTime must not fire). */
  private final Set<String> joinedSinceColdStart = ConcurrentHashMap.newKeySet();
  private final Map<UUID, String> autoConnectTargets = new ConcurrentHashMap<>();
  private final ConfigurationHoldingCoordinator configurationHolding;
  private record ConfigurationDispatch(Player owner, String target) {}
  private final Map<UUID, ConfigurationDispatch> configurationDispatches = new ConcurrentHashMap<>();

  private boolean hasConfigurationDispatch(String target) {
    return configurationDispatches.values().stream().anyMatch(d ->
        d.target().equalsIgnoreCase(target) && d.owner().isActive()
            && proxyServer.getPlayer(d.owner().getUniqueId()).orElse(null) == d.owner());
  }

  public void shutdownConfigurationHolding() {
    configurationHolding.shutdown();
    configurationDispatches.clear();
  }

  /**
   * A dispatch claim must survive disconnect until its backend outcome is known.
   * Never remove an old session's claim merely because the UUID reconnects.
   */
  private record CoordinatedDispatch(Player owner, String target, AdmissionGate.Dispatch claim,
      java.util.concurrent.atomic.AtomicBoolean startedOrSettled) {
    CoordinatedDispatch(Player owner, String target, AdmissionGate.Dispatch claim) {
      this(owner, target, claim, new java.util.concurrent.atomic.AtomicBoolean());
    }
  }

  private final Map<UUID, CoordinatedDispatch> coordinatedDispatches = new ConcurrentHashMap<>();

  private boolean trackCoordinatedDispatch(Player player, String target, AdmissionGate.Dispatch claim) {
    if (player == null || target == null || claim == null || !hasVirtualPostLoginAdmission(player)) {
      return false;
    }
    return coordinatedDispatches.putIfAbsent(player.getUniqueId(),
        new CoordinatedDispatch(player, target, claim)) == null;
  }

  /**
   * Atomically mark the exact tracked attempt as started before initiating a
   * backend connection. A failed mark must never initiate that connection.
   */
  private boolean markCoordinatedDispatchStarted(Player player, String target) {
    if (player == null || target == null || !hasVirtualPostLoginAdmission(player)) return false;
    CoordinatedDispatch tracked = coordinatedDispatches.get(player.getUniqueId());
    return tracked != null && tracked.owner() == player
        && tracked.target().equalsIgnoreCase(target)
        && tracked.startedOrSettled().compareAndSet(false, true);
  }

  /**
   * A backend connection may be initiated only after an exact tracked dispatch
   * has atomically entered its started state. The caller must invoke the
   * connection operation immediately after a successful return, without any
   * intervening asynchronous wait. This does not itself initiate a connection.
   */
  private boolean authorizeTrackedConnectionStart(Player player, RegisteredServer backend) {
    if (player == null || backend == null || !player.isActive()) return false;
    String target = backend.getServerInfo().getName();
    if (proxyServer.getServer(target).orElse(null) != backend) return false;
    return markCoordinatedDispatchStarted(player, target);
  }

  /**
   * Register a claimed dispatch, or settle it once it is certain no connection
   * was started. Never discard an untracked claim without finishing it.
   * The caller must not invoke this after a connection attempt may have begun.
   */
  private boolean trackOrFinishUndispatched(Player player, String target,
      AdmissionGate.Dispatch claim) {
    if (trackCoordinatedDispatch(player, target, claim)) return true;
    if (claim != null) {
      try {
        claim.finish().whenComplete((released, failure) -> {
          if (failure != null || !Boolean.TRUE.equals(released)) {
            logger.warn("Undispatched admission release was not confirmed for {}",
                player == null ? "unknown player" : player.getUniqueId());
          }
        });
      } catch (RuntimeException failure) {
        logger.warn("Undispatched admission release failed: {}", failure.toString());
      }
    }
    return false;
  }

  /**
   * Settle an already-tracked dispatch only when the caller has definitive
   * evidence that no backend connection was initiated or remains in flight.
   * Disconnect alone is not sufficient evidence.
   */
  private boolean settleUnstartedCoordinatedDispatch(Player player, String target) {
    if (player == null || target == null) return false;
    UUID id = player.getUniqueId();
    CoordinatedDispatch tracked = coordinatedDispatches.get(id);
    if (tracked == null || tracked.owner() != player
        || !tracked.target().equalsIgnoreCase(target)) return false;
    if (!tracked.startedOrSettled().compareAndSet(false, true)) return false;
    if (!coordinatedDispatches.remove(id, tracked)) return false;
    try {
      tracked.claim().finish().whenComplete((released, failure) -> {
        if (failure != null || !Boolean.TRUE.equals(released)) {
          logger.warn("Unstarted admission dispatch release was not confirmed for {}", id);
        }
      });
    } catch (RuntimeException failure) {
      logger.warn("Unstarted admission dispatch release failed for {}: {}",
          id, failure.toString());
    }
    return true;
  }

  /**
   * Finish a started dispatch only after the connection attempt has completed
   * with a definitive failure and cannot subsequently reach the backend.
   * A timeout, disconnect, or unknown callback outcome is NOT sufficient proof.
   * Callers must not use this for attempts that may still be in flight.
   */
  private boolean settleDefinitivelyFailedCoordinatedDispatch(Player player, String target) {
    if (player == null || target == null) return false;
    UUID id = player.getUniqueId();
    CoordinatedDispatch tracked = coordinatedDispatches.get(id);
    if (tracked == null || tracked.owner() != player
        || !tracked.target().equalsIgnoreCase(target)
        || !tracked.startedOrSettled().get()) return false;
    if (!coordinatedDispatches.remove(id, tracked)) return false;
    try {
      tracked.claim().finish().whenComplete((released, failure) -> {
        if (failure != null || !Boolean.TRUE.equals(released)) {
          logger.warn("Failed backend dispatch release was not confirmed for {}", id);
        }
      });
    } catch (RuntimeException failure) {
      logger.warn("Failed backend dispatch release failed for {}: {}", id, failure.toString());
    }
    return true;
  }

  /**
   * Observe an asynchronous connect callback without treating it as proof of
   * terminal failure. Exceptions, null results and non-success statuses can
   * still be followed by retries or delayed post-connect events. Only the
   * post-connect event or a separately proven terminal failure may release.
   */
  private boolean observeCoordinatedConnectionOutcome(Player player, String target,
      ConnectionRequestBuilder.Result result, Throwable failure) {
    if (player == null || target == null) return false;
    CoordinatedDispatch tracked = coordinatedDispatches.get(player.getUniqueId());
    if (tracked == null || tracked.owner() != player
        || !tracked.target().equalsIgnoreCase(target)
        || !tracked.startedOrSettled().get()) return false;
    if (failure != null || result == null) {
      logger.debug("Coordinated connection outcome remains uncertain for {}", player.getUniqueId());
      return true;
    }
    logger.debug("Coordinated connection callback for {} -> {}: {}",
        player.getUniqueId(), target, result.getStatus());
    return true;
  }

  /**
   * Only a confirmed join of the exact player and backend can finish a claim.
   * A disconnect alone is not proof that a pending connection cannot arrive.
   */
  private void confirmCoordinatedDispatch(Player player, String target) {
    if (player == null || target == null) return;
    UUID id = player.getUniqueId();
    CoordinatedDispatch tracked = coordinatedDispatches.get(id);
    if (tracked == null || tracked.owner() != player || !tracked.target().equalsIgnoreCase(target)
        || proxyServer.getPlayer(id).orElse(null) != player) return;
    if (!coordinatedDispatches.remove(id, tracked)) return;
    tracked.claim().finish().whenComplete((released, failure) -> {
      if (failure != null || !Boolean.TRUE.equals(released)) {
        logger.warn("Confirmed backend join but admission release was not confirmed for {}", id);
      }
    });
  }

  // Track admission by connection identity, not merely by account UUID.
  private final Map<UUID, Player> postLoginPlayers = new ConcurrentHashMap<>();

  @Subscribe
  public void onVirtualPostLogin(PostLoginEvent event) {
    Player player = event.getPlayer();
    boolean coordinated = startupPowerSettings != null
        && startupPowerSettings.mode()
            == de.tubyoub.velocitypteropower.service.PowerCoordinatorSettings.Mode.ENABLED;
    if ((coordinated || configurationManager.isVirtualLimboInitialLoginEnabled()
        || configurationManager.hasExplicitInitialHolding())
        && player.isActive()) {
      postLoginPlayers.put(player.getUniqueId(), player);
      if (!player.isActive()) {
        forgetVirtualAdmission(player);
      }
    }
  }

  @Subscribe
  public void onVirtualDisconnect(DisconnectEvent event) {
    Player player = event.getPlayer();
    forgetVirtualAdmission(player);
    configurationHolding.disconnect(player);
    configurationDispatches.computeIfPresent(player.getUniqueId(),
        (id, dispatch) -> dispatch.owner() == player ? null : dispatch);
    cancelDisconnectedAdmission(player);
  }

  private void cancelDisconnectedAdmission(Player player) {
    if (admissionGate == null || startupPowerSettings == null
        || startupPowerSettings.mode()
            != de.tubyoub.velocitypteropower.service.PowerCoordinatorSettings.Mode.ENABLED) {
      return;
    }
    UUID playerId = player.getUniqueId();
    try {
      // Exact connection identity protects a replacement session. A claimed
      // dispatch remains reserved until its own completion is confirmed.
      admissionGate.cancel(playerId, player).whenComplete((released, failure) -> {
        if (failure != null || !Boolean.TRUE.equals(released)) {
          logger.warn("Admission cleanup not confirmed for {}", playerId);
        }
      });
    } catch (RuntimeException failure) {
      logger.warn("Admission cancellation failed for {}: {}", playerId, failure.toString());
    }
  }

  private void forgetVirtualAdmission(Player player) {
    postLoginPlayers.computeIfPresent(player.getUniqueId(),
        (id, admitted) -> admitted == player ? null : admitted);
  }

  private boolean hasVirtualPostLoginAdmission(Player player) {
    return player.isActive()
        && postLoginPlayers.get(player.getUniqueId()) == player
        && proxyServer.getPlayer(player.getUniqueId()).orElse(null) == player;
  }

  /** Eligibility only; the caller must still complete all offline-target admission checks. */
  private boolean isInitialVirtualHoldingEligible(ServerPreConnectEvent event, Player player) {
    InitialHoldingMode mode = configurationManager.getInitialHoldingMode(
        event.getOriginalServer().getServerInfo().getName());
    boolean enabled = mode == InitialHoldingMode.VIRTUAL_LIMBO
        ? configurationManager.isVirtualLimboEnabled()
        : (mode == null || mode == InitialHoldingMode.INHERIT)
            && configurationManager.isVirtualLimboInitialLoginEnabled();
    if (!enabled
        || virtualLimbo == null
        || event.getPlayer() != player
        || !hasVirtualPostLoginAdmission(player)
        || event.getPreviousServer() != null
        || player.getCurrentServer().isPresent()
        || !event.getResult().isAllowed()
        || event.getResult().getServer().filter(event.getOriginalServer()::equals).isEmpty()) {
      return false;
    }
    var version = player.getProtocolVersion();
    if (version == null || !version.isSupported()) return false;
    var state = player.getProtocolState();
    return version.compareTo(ProtocolVersion.MINECRAFT_1_20_2) < 0
        ? state == ProtocolState.PLAY
        : state == ProtocolState.CONFIGURATION;
  }

  // Optional integration: null preserves the original physical holding behavior.
  private volatile de.tubyoub.velocitypteropower.service.VirtualLimboCoordinator virtualLimbo;

  public void setVirtualLimboCoordinator(
      de.tubyoub.velocitypteropower.service.VirtualLimboCoordinator coordinator) {
    this.virtualLimbo = coordinator;
  }

  private boolean hasVirtualWaiter(UUID playerId, String target) {
    var coordinator = virtualLimbo;
    return coordinator != null && coordinator.isWaitingFor(playerId, target);
  }


  public PlayerConnectionHandler(ProxyServer proxyServer, VelocityPteroPower plugin) {
    this(proxyServer, plugin, null, plugin.getConfigurationManager().getPowerCoordinatorSettings());
  }

  public PlayerConnectionHandler(ProxyServer proxyServer, VelocityPteroPower plugin,
      de.tubyoub.velocitypteropower.service.AdmissionGate admissionGate,
      de.tubyoub.velocitypteropower.service.PowerCoordinatorSettings startupPowerSettings) {
    this(proxyServer, plugin, admissionGate, startupPowerSettings, ConfigurationHoldingGateway.velocity());
  }

  PlayerConnectionHandler(ProxyServer proxyServer, VelocityPteroPower plugin,
      AdmissionGate admissionGate,
      de.tubyoub.velocitypteropower.service.PowerCoordinatorSettings startupPowerSettings,
      ConfigurationHoldingGateway configurationGateway) {
    this.proxyServer = proxyServer;
    this.configurationHolding = new ConfigurationHoldingCoordinator(
        proxyServer, configurationGateway, log,
        task -> proxyServer.getScheduler().buildTask(plugin, task).schedule());
    this.plugin = plugin;
    this.logger = plugin.getFilteredLogger();
    this.configurationManager = plugin.getConfigurationManager();
    this.startupPowerSettings = startupPowerSettings;
    this.admissionGate = admissionGate;
    this.messagesManager = plugin.getMessagesManager();
    this.apiClient = plugin.getApiClient();
    this.rateLimitTracker = plugin.getRateLimitTracker();
    this.serverInfoMap = plugin.getServerInfoMap();
    this.startingServers = plugin.getStartingServers();
    this.waitingPlayers = plugin.getWaitingPlayers();
    this.playerCooldowns = plugin.getPlayerCooldowns();
    this.startInitiators = plugin.getStartInitiators();
  }

  /**
   * True if players are queued waiting for this server, or a startup watcher/settle is active.
   */
  public boolean hasActiveWaiters(String serverName) {
    Set<UUID> waiting = waitingPlayers.get(serverName);
    if (waiting != null && !waiting.isEmpty()) {
      return true;
    }
    return activeStartupWatchers.contains(serverName) || settlingServers.contains(serverName)
        || hasConfigurationDispatch(serverName);
  }

  /** Idle-stop is unsafe while waiters, settle, watchers, or an in-flight start exist. */
  public boolean isSafeToIdleStop(String serverName) {
    return !hasActiveWaiters(serverName) && !startingServers.contains(serverName);
  }

  public Map<String, Long> getStartupWatcherDeadlines() {
    return startupWatcherDeadlines;
  }

  public Set<String> getActiveStartupWatchers() {
    return activeStartupWatchers;
  }

  /**
   * Cancels any pending connect retries and removes the player from waiting lists.
   * Called on player disconnect.
   */
  public void cancelPendingConnect(Player player) {
    if (configurationHolding.disconnect(player)) return;
    UUID playerId = player.getUniqueId();
    Player registered = proxyServer.getPlayer(playerId).orElse(null);
    if (registered != null && registered != player) return;
    var coordinator = virtualLimbo;
    if (coordinator != null) {
      var session = coordinator.find(playerId).orElse(null);
      if (session != null && coordinator.find(player)
          .filter(owned -> owned.ticket().equals(session.ticket())).isEmpty()) return;
      if (session != null) {
        try {
          if (!coordinator.cancel(session.ticket())) return;
        } catch (RuntimeException failure) {
          logger.warn("Virtual holding cleanup failed for {}: {}", playerId, failure.toString());
        }
      }
      if (coordinator.find(playerId).isPresent()) return;
    }
    registered = proxyServer.getPlayer(playerId).orElse(null);
    if (registered != null && registered != player) return;
    clearPendingConnectState(playerId);
  }

  public void cancelPendingConnect(UUID playerId) {
    Player current = proxyServer.getPlayer(playerId).orElse(null);
    if (current != null) {
      var session = configurationHolding.find(current);
      if (session != null) {
        configurationHolding.cancel(session, Component.text("Server waiting cancelled."));
        return;
      }
    }
    var coordinator = virtualLimbo;
    if (coordinator != null) {
      coordinator.find(playerId).ifPresent(session -> {
        try {
          coordinator.cancel(session.ticket());
        } catch (RuntimeException failure) {
          logger.warn("Virtual holding cleanup failed for {}: {}", playerId, failure.toString());
        }
      });
    }
    clearPendingConnectState(playerId);
  }

  private void clearPendingConnectState(UUID playerId) {
    softRequeueAttempts.remove(playerId);
    PendingConnect pending = pendingConnects.remove(playerId);
    if (pending != null) {
      pending.cancelled = true;
    }
    autoConnectTargets.remove(playerId);
    for (Map.Entry<String, Set<UUID>> entry : waitingPlayers.entrySet()) {
      Set<UUID> waiting = entry.getValue();
      if (waiting.remove(playerId)) {
        clearStartingStateIfEmpty(entry.getKey());
      }
    }
    // Keep persistent queue entry so reconnect can resume (cleared on success / TTL)
  }

  /** Resume a persisted wait after reconnect, if any. */
  public void tryResumePersistentQueue(Player player) {
    if (startupPowerSettings != null && startupPowerSettings.mode()
        != de.tubyoub.velocitypteropower.service.PowerCoordinatorSettings.Mode.DISABLED) return;
    if (!configurationManager.isPersistentQueueEnabled() || plugin.getPersistentQueueService() == null) {
      return;
    }
    var entry = plugin.getPersistentQueueService().get(player.getUniqueId());
    if (entry == null || entry.targetServer == null) {
      return;
    }
    PteroServerInfo info = serverInfoMap.get(entry.targetServer);
    if (info == null) {
      plugin.getPersistentQueueService().clear(player.getUniqueId());
      return;
    }
    // A resumed wait can trigger a capacity start, so it must pass the same gates a fresh
    // connect does: whitelist, maintenance, and the single-use start password.
    String target = entry.targetServer;
    var passwords = plugin.getStartPasswordService();
    boolean blocked =
        (plugin.getWhitelistManager() != null
            && !plugin.getWhitelistManager().isPlayerWhitelisted(target, player.getUsername()))
        || (plugin.getMaintenanceCoordinator() != null
            && plugin.getMaintenanceCoordinator().isBlocked(player, target))
        || (passwords != null
            && passwords.requiresPassword(target)
            && !passwords.canBypass(player)
            && !passwords.isAuthorized(player.getUniqueId(), target)
            && !apiClient.isServerOnline(target, info.getServerId()));
    if (blocked) {
      logger.info("Not resuming persistent queue for {} → {} (whitelist/maintenance/start password).",
          player.getUsername(), target);
      plugin.getPersistentQueueService().clear(player.getUniqueId());
      return;
    }
    logger.info(
        "Resuming persistent queue for {} → {}",
        player.getUsername(),
        entry.targetServer);
    scheduleDelayedConnect(player, entry.targetServer, info);
  }

  @Subscribe(priority = 10)
  public EventTask onServerPreConnectEvent(ServerPreConnectEvent event) {
    // The synchronous admission path retains the power-coordination activation guard.
    return onServerPreConnect(event);
  }

  /**
   * Prepare a fail-closed asynchronous admission event for the original route.
   * The caller must own the full reservation lifecycle before using this task.
   * Until then the subscribed event retains its activation guard.
   */
  private EventTask prepareAdmissionEvent(ServerPreConnectEvent event,
      java.util.function.Consumer<AdmissionGate.Result> completion) {
    Player player = event.getPlayer();
    RegisteredServer target = event.getOriginalServer();
    boolean originalRouteAllowed = event.getResult().isAllowed()
        && event.getResult().getServer().filter(target::equals).isPresent();
    event.setResult(ServerPreConnectEvent.ServerResult.denied());
    if (!originalRouteAllowed || admissionGate == null || startupPowerSettings == null
        || startupPowerSettings.mode()
            != de.tubyoub.velocitypteropower.service.PowerCoordinatorSettings.Mode.ENABLED
        || !hasVirtualPostLoginAdmission(player)) {
      return null;
    }
    return AdmissionEventTask.acquire(admissionGate, startupPowerSettings,
        player.getUniqueId(), player, target.getServerInfo().getName(), result -> {
          // Disconnect may have cancelled before the registry entry existed.
          // Recheck after acquisition and let the event bridge cancel this exact
          // attempt before resuming the denied event.
          if (!hasVirtualPostLoginAdmission(player)) {
            throw new IllegalStateException("Player session ended during admission");
          }
          completion.accept(result);
        });
  }

  /**
   * Revalidate an asynchronous result before handing it to the connection lifecycle.
   * This is an eligibility check only, not permission to dispatch a connection.
   */
  private boolean isAdmissionResultEligible(ServerPreConnectEvent event,
      AdmissionGate.Result result) {
    Player player = event.getPlayer();
    return admissionGate != null
        && result != null
        && result.decision() == AdmissionGate.Decision.RESERVED
        && !event.getResult().isAllowed()
        && hasVirtualPostLoginAdmission(player)
        && admissionGate.isCurrentReservation(player.getUniqueId(), player, result);
  }

  /**
   * Claim a single dispatch for the exact admitted target. The caller must
   * retain the returned handle until backend arrival or definitive failure.
   * This helper does not authorize the event or initiate a connection.
   */
  private java.util.Optional<AdmissionGate.Dispatch> claimAdmissionDispatch(
      ServerPreConnectEvent event, AdmissionGate.Result result) {
    if (!isAdmissionResultEligible(event, result) || result.entry() == null
        || startupPowerSettings == null
        || startupPowerSettings.mode()
            != de.tubyoub.velocitypteropower.service.PowerCoordinatorSettings.Mode.ENABLED) {
      return java.util.Optional.empty();
    }
    String alias = event.getOriginalServer().getServerInfo().getName();
    try {
      if (startupPowerSettings.serverUuid(alias)
          .filter(result.entry().server()::equals).isEmpty()) {
        return java.util.Optional.empty();
      }
    } catch (IllegalArgumentException invalidAlias) {
      return java.util.Optional.empty();
    }
    Player player = event.getPlayer();
    return admissionGate.claimDispatch(player.getUniqueId(), player, result);
  }

  /**
   * Bind the reserved admission to exactly one tracked dispatch before any
   * backend connection is initiated. This is not a connection authorization.
   * The caller must use AdmissionEventTask's exact-attempt cleanup if this
   * method throws before a dispatch has been claimed.
   */
  private AdmissionGate.Dispatch claimAndTrackAdmissionDispatch(
      ServerPreConnectEvent event, AdmissionGate.Result result) {
    AdmissionGate.Dispatch claim = claimAdmissionDispatch(event, result)
        .orElseThrow(() -> new IllegalStateException(
            "Admission reservation is not eligible for dispatch"));
    Player player = event.getPlayer();
    if (!trackOrFinishUndispatched(player,
        event.getOriginalServer().getServerInfo().getName(), claim)) {
      throw new IllegalStateException("Admission dispatch tracking was rejected");
    }
    return claim;
  }

  // Retain the synchronous entry point for legacy callers and existing tests.
  public EventTask onServerPreConnect(ServerPreConnectEvent event) {
    Player player = event.getPlayer();
    RegisteredServer targetServer = event.getOriginalServer();
    String serverName = targetServer.getServerInfo().getName();

    // Until every connection path is coordinated, never silently fall back to
    // unreserved backend connections when coordination was requested.
    if (startupPowerSettings != null && startupPowerSettings.mode()
        != de.tubyoub.velocitypteropower.service.PowerCoordinatorSettings.Mode.DISABLED) {
      rejectConnection(event, player, Component.text("Power coordination is not ready for connections."));
      return null;
    }

    // Experimental initial waiting must respect an earlier listener's denial or reroute.
    if ((configurationManager.isVirtualLimboInitialLoginEnabled()
        || configurationManager.hasExplicitInitialHolding())
        && event.getPreviousServer() == null
        && (!event.getResult().isAllowed()
            || event.getResult().getServer().filter(targetServer::equals).isEmpty())) {
      return null;
    }

    // Public API: allow addons to intercept and reroute/cancel before any internal logic
    try {
      var api = VPPApiProvider.get();
      if (api != null) {
        RegisteredServer prevServer = event.getPreviousServer();
        String prev = prevServer != null ? prevServer.getServerInfo().getName() : null;

        // 1) Consult RoutingProvider SPI (highest priority first)
        try {
          if (api.hasRoutingProvider()) {
            String reason = (prev == null ? "INITIAL" : "SWITCH");
            var ctx = new PlayerRouteContext(player.getUniqueId(), player.getUsername(), serverName, reason);
            boolean handled = api.selectRoute(ctx);
            if (handled) {
              if (ctx.isCancelled()) {
                event.setResult(ServerPreConnectEvent.ServerResult.denied());
                return null;
              }
              String t = ctx.getTargetServer();
              if (t != null && !t.equalsIgnoreCase(serverName)) {
                proxyServer.getServer(t).ifPresentOrElse(rs -> event.setResult(ServerPreConnectEvent.ServerResult.allowed(rs)), () -> event.setResult(ServerPreConnectEvent.ServerResult.denied()));
                return null;
              }
              // If handled but no override, continue with default/event flow
            }
          }
        } catch (Throwable ignored2) {}

        // 2) Event-based interception (pre-events)
        if (prev == null) {
          var evt = new PlayerPreConnectEvent(player.getUniqueId(), player.getUsername(), serverName, serverName);
          api.getEventBus().post(evt);
          if (evt.isCancelled()) {
            event.setResult(ServerPreConnectEvent.ServerResult.denied());
            return null;
          }
          String t = evt.getTargetServer();
          if (t != null && !t.equalsIgnoreCase(serverName)) {
            proxyServer.getServer(t).ifPresentOrElse(rs -> event.setResult(ServerPreConnectEvent.ServerResult.allowed(rs)), () -> event.setResult(ServerPreConnectEvent.ServerResult.denied()));
            return null;
          }
        } else {
          var evt = new PlayerPreServerSwitchEvent(player.getUniqueId(), player.getUsername(), prev, serverName, "UNKNOWN");
          api.getEventBus().post(evt);
          if (evt.isCancelled()) {
            event.setResult(ServerPreConnectEvent.ServerResult.denied());
            return null;
          }
          String t = evt.getTargetServer();
          if (t != null && !t.equalsIgnoreCase(serverName)) {
            proxyServer.getServer(t).ifPresentOrElse(rs -> event.setResult(ServerPreConnectEvent.ServerResult.allowed(rs)), () -> event.setResult(ServerPreConnectEvent.ServerResult.denied()));
            return null;
          }
        }
      }
    } catch (Throwable ignored) {}

    PteroServerInfo serverInfo = serverInfoMap.get(serverName);
    if (serverInfo == null) {
      handleUnmanagedServer(player, serverName);
      return null;
    }

    // Maintenance SPI — built-in and/or any external provider (kennytv, addons, …)
    var maintCoord = plugin.getMaintenanceCoordinator();
    if (maintCoord != null) {
      var decision = maintCoord.evaluate(player, serverName);
      if (decision.isBlocked()) {
        logger.debug(
            "Not starting '{}' for {} — maintenance provider '{}' blocks this server.",
            serverName,
            player.getUsername(),
            decision.sourceId());
        handleMaintenanceBlocked(event, player, serverName, decision.detail());
        return null;
      }
    }

    if (!plugin.getWhitelistManager().isPlayerWhitelisted(serverName, player.getUsername())) {
      if (event.getPreviousServer() == null) {
        event.setResult(ServerPreConnectEvent.ServerResult.denied());
        player.disconnect(
            messagesManager.prefixed(MessageKey.CONNECT_NOT_WHITELISTED));
        return null;
      }
      // Player is trying to switch to a whitelisted server they are not allowed on.
      // Inform and deny without starting the target server or sending them to limbo.
      player.sendMessage(messagesManager.prefixed(MessageKey.CONNECT_NOT_WHITELISTED));
      event.setResult(ServerPreConnectEvent.ServerResult.denied());
      return null;
    }

    String serverId = serverInfo.getServerId();

    // Allow VPP's own startup-wait / retry / auto-connect transfer through without being blocked
    // by alreadyManagingStart, playerStartCooldown, or consumed startPassword checks.
    PendingConnect activePending = pendingConnects.get(player.getUniqueId());
    boolean vppInitiated =
        activePending != null
            && activePending.owner == player
            && !activePending.cancelled
            && activePending.transferRequested
            && activePending.serverName.equalsIgnoreCase(serverName);
    if (vppInitiated) {
      logger.debug(
          "Allowing VPP-initiated transfer for {} -> {}.",
          player.getUsername(),
          serverName);
      return null;
    }

    if (isPlayerOnCooldown(player, serverName) && event.getPreviousServer() != null) {
      event.setResult(ServerPreConnectEvent.ServerResult.denied());
      return null;
    }

    // Already starting / settling / queued — skip blocking online check on the event thread
    final UUID observedGeneration;
    final boolean alreadyManagingStart;
    synchronized (startingServers) {
      observedGeneration = plugin.getStartingServerGenerations().get(serverName);
      alreadyManagingStart = startingServers.contains(serverName)
          || settlingServers.contains(serverName);
    }
    boolean managedOrWaiting = alreadyManagingStart || activeStartupWatchers.contains(serverName)
        || settlingServers.contains(serverName)
        || !waitingPlayers.getOrDefault(serverName, Set.of()).isEmpty();
    boolean isOnline = managedOrWaiting
        ? false
        : apiClient.isServerOnline(serverName, serverId);

    // Single-use start password (#32): required before cold-start
    var passwordService = plugin.getStartPasswordService();
    if (!isOnline
        && passwordService != null
        && passwordService.requiresPassword(serverName)
        && !passwordService.canBypass(player)
        && !passwordService.isAuthorized(player.getUniqueId(), serverName)) {
      rejectConnection(event, player, messagesManager.prefixed(
          MessageKey.CONNECT_PASSWORD_REQUIRED, "server", serverName));
      return null;
    }

    if (isOnline) {
      // If the player is already connected to the target server, do not attempt a transfer
      boolean alreadyOnTarget = player
          .getCurrentServer()
          .map(cs -> cs.getServer().getServerInfo().getName().equalsIgnoreCase(serverName))
          .orElse(false);
      if (alreadyOnTarget) {
        logger.debug("Player {} is already connected to {}. Suppressing transfer.", player.getUsername(), serverName);
        event.setResult(ServerPreConnectEvent.ServerResult.denied());
        return null;
      }
      synchronized (startingServers) {
        // The panel response may predate a newly claimed start.
        if (startingServers.contains(serverName)
            && !java.util.Objects.equals(observedGeneration,
                plugin.getStartingServerGenerations().get(serverName))) {
          event.setResult(ServerPreConnectEvent.ServerResult.denied());
          return null;
        }
        releaseObservedStartingState(serverName, observedGeneration);
        joinedSinceColdStart.add(serverName);
      }
      logger.debug("Server {} is online. Allowing connection for {}.", serverName, player.getUsername());
      return null;
    }

    return handleOfflineServerConnection(event, player, serverName, serverId, serverInfo);
  }

  private void handleUnmanagedServer(Player player, String serverName) {
    logger.debug("Server '{}' is not managed by VelocityPteroPower.", serverName);
    if (configurationManager.isServerNotFoundMessage()) {
      player.sendMessage(
          messagesManager.prefixed(
              MessageKey.CONNECT_UNMANAGED_SERVER, "server", serverName));
    }
  }

  private boolean isPlayerOnCooldown(Player player, String serverName) {
    long currentTime = System.currentTimeMillis();
    long lastStartTime = playerCooldowns.getOrDefault(player.getUniqueId(), 0L);
    int cooldownMillis = configurationManager.getPlayerCommandCooldown() * 1000;

    if (configurationManager.getPlayerCommandCooldown() <= 0){
        return false;
    }

    if (currentTime - lastStartTime < cooldownMillis) {
      long remainingSeconds =
          TimeUnit.MILLISECONDS.toSeconds(cooldownMillis - (currentTime - lastStartTime)) + 1;
      player.sendMessage(
          messagesManager.prefixed(
              MessageKey.COMMAND_COOLDOWN_ACTIVE, "timeout", String.valueOf(remainingSeconds)));
      logger.debug(
          "Player {} is on cooldown for starting server {}.",
          player.getUsername(),
          serverName);
      return true;
    }
    return false;
  }

  /**
   * Only admitted players already connected to a backend may enter here.
   * Initial login requires a separate, authentication-safe integration.
   */
  private boolean tryVirtualHolding(ServerPreConnectEvent event, Player player,
      String serverName, PteroServerInfo serverInfo) {
    return tryVirtualHolding(event, player, serverName, serverInfo,
        MessageKey.CONNECT_SERVER_STARTING);
  }

  private boolean tryVirtualHolding(ServerPreConnectEvent event, Player player,
      String serverName, PteroServerInfo serverInfo, MessageKey waitingMessage) {
    var coordinator = virtualLimbo;
    boolean initial = isInitialVirtualHoldingEligible(event, player);
    // Virtual waiting is independent of the physical holding-server setting.
    boolean switching = configurationManager.isVirtualLimboEnabled()
        && event.getPreviousServer() != null && player.isActive()
        && player.getCurrentServer().isPresent()
        && player.getProtocolState() == ProtocolState.PLAY
        && proxyServer.getPlayer(player.getUniqueId()).orElse(null) == player
        && event.getResult().isAllowed()
        && event.getResult().getServer().filter(event.getOriginalServer()::equals).isPresent();
    if (coordinator == null || (!initial && !switching)) {
      return false;
    }
    // Do not replace an existing virtual session with a second one.
    if (coordinator.find(player.getUniqueId()).isPresent()) {
      event.setResult(ServerPreConnectEvent.ServerResult.denied());
      return true;
    }
    event.setResult(ServerPreConnectEvent.ServerResult.denied());
    boolean accepted = coordinator.enter(player, serverName, failure -> {
      logger.warn("Virtual holding entry failed for {}: {}", player.getUsername(), failure.toString());
      // Do not clean up a replacement connection's queue on a late callback.
      if (proxyServer.getPlayer(player.getUniqueId()).orElse(null) != player
          || coordinator.find(player.getUniqueId()).isPresent()) return;
      removeWaitingPlayer(player.getUniqueId(), serverName);
      if (initial && player.isActive()) {
        player.disconnect(Component.text("Virtual waiting could not be started. Please reconnect."));
      }
    });
    if (!accepted) {
      if (initial && player.isActive()
          && coordinator.find(player.getUniqueId()).isEmpty()) {
        player.disconnect(Component.text("Virtual waiting is unavailable. Please reconnect."));
      }
      return true;
    }
    if (player.isActive() && coordinator.find(player)
        .map(s -> s.ticket().target().equalsIgnoreCase(serverName)).orElse(false)) {
      var entry = coordinator.find(player).orElse(null);
      scheduleDelayedConnect(player, serverName, serverInfo);
      if (entry != null && entry.ticket().target().equalsIgnoreCase(serverName)) {
        var ticket = entry.ticket();
        proxyServer.getScheduler().buildTask(plugin, () -> {
          if (!coordinator.expireEntry(ticket)) return;
          // A replacement session, pending connect, or replacement connection owns
          // the player now; this old entry timeout must not clean up that state.
          if (proxyServer.getPlayer(player.getUniqueId()).orElse(null) != player
              || coordinator.find(player.getUniqueId()).isPresent()
              || pendingConnects.containsKey(player.getUniqueId())) return;
          autoConnectTargets.remove(player.getUniqueId(), serverName);
          removeWaitingPlayer(player.getUniqueId(), serverName);
          if (player.isActive()
              && proxyServer.getPlayer(player.getUniqueId()).orElse(null) == player
              && coordinator.find(player.getUniqueId()).isEmpty()
              && !pendingConnects.containsKey(player.getUniqueId())) {
            player.disconnect(Component.text("Virtual waiting entry timed out. Please reconnect."));
          }
        }).delay(30, TimeUnit.SECONDS).schedule();
      }
      player.sendMessage(messagesManager.prefixed(waitingMessage, "server", serverName));
    }
    return true;
  }

  private boolean wantsConfigurationHolding(ServerPreConnectEvent event, String target) {
    return event.getPreviousServer() == null
        && configurationManager.getInitialHoldingMode(target) == InitialHoldingMode.CONFIGURATION;
  }

  private boolean canConfigurationHold(ServerPreConnectEvent event, Player player) {
    var version = player.getProtocolVersion();
    return hasVirtualPostLoginAdmission(player)
        && player.getCurrentServer().isEmpty()
        && version != null && version.isSupported()
        && version.compareTo(ProtocolVersion.MINECRAFT_1_20_2) >= 0
        && player.getProtocolState() == ProtocolState.CONFIGURATION
        && event.getResult().isAllowed()
        && event.getResult().getServer().filter(event.getOriginalServer()::equals).isPresent();
  }

  private EventTask holdConfiguration(ServerPreConnectEvent event, Player player,
      String target, PteroServerInfo info) {
    // Allow the shared watcher's initial delay, polling and settle window;
    // its normal timeout remains authoritative. This independent timer only
    // bounds orphaned waits if the shared watcher cannot complete.
    long timeout = Math.max(1L, configurationManager.resolveStartupTimeout(info))
        + Math.max(0L, configurationManager.getStartupInitialCheckDelay())
        + Math.max(0L, configurationManager.resolvePollInterval(info))
        + Math.max(0L, info.getJoinDelay()) + 15L;
    return configurationHolding.hold(event, timeout,
        () -> scheduleDelayedConnect(player, target, info),
        (session, outcome) -> {
          Player current = proxyServer.getPlayer(player.getUniqueId()).orElse(null);
          if (current != null && current != player) return;
          if (outcome == ConfigurationHoldingCoordinator.Outcome.READY) {
            configurationDispatches.put(player.getUniqueId(), new ConfigurationDispatch(player, target));
            // A later routing listener can redirect or deny the original event.
            // Never let the persisted target override that decision.
            removeWaitingPlayer(player.getUniqueId(), target);
          } else if (outcome == ConfigurationHoldingCoordinator.Outcome.DISCONNECTED) {
            clearPendingConnectState(player.getUniqueId()); // preserve reconnect TTL
          } else {
            removeWaitingPlayer(player.getUniqueId(), target);
          }
        });
  }

  private EventTask handleOfflineServerConnection(
      ServerPreConnectEvent event,
      Player player,
      String serverName,
      String serverId,
      PteroServerInfo serverInfo) {
    boolean configuration = wantsConfigurationHolding(event, serverName);
    if (configuration && (!canConfigurationHold(event, player) || !configurationHolding.available(player))) {
      rejectConnection(event, player, Component.text("Configuration waiting requires a compatible initial login and Velocity runtime."));
      return null;
    }
    if (startingServers.contains(serverName) && event.getPreviousServer() != null) {
      UUID initiator = startInitiators.get(serverName);
      MessageKey key = (initiator != null && initiator.equals(player.getUniqueId()))
          ? MessageKey.CONNECT_SERVER_STARTING_INITIATOR
          : MessageKey.CONNECT_SERVER_STARTING;
      if (tryVirtualHolding(event, player, serverName, serverInfo)) return null;
      // If configured, route the player to limbo (or lobby fallback) instead of denying
      if (configurationManager.isSendToLimboOnStart()) {
        Optional<RegisteredServer> holdingOpt = findHoldingServer();
        if (holdingOpt.isPresent()) {
          RegisteredServer holding = holdingOpt.get();
          boolean alreadyOnHolding = event.getPreviousServer().equals(holding);
          if (!alreadyOnHolding) {
            logger.info("Server '{}' is already starting. Redirecting {} to holding '{}' while waiting.",
                serverName, player.getUsername(), holding.getServerInfo().getName());
            player.sendMessage(messagesManager.prefixed(key, "server", serverName));
            event.setResult(ServerPreConnectEvent.ServerResult.allowed(holding));
          } else {
            player.sendMessage(messagesManager.prefixed(key, "server", serverName));
            event.setResult(ServerPreConnectEvent.ServerResult.denied());
          }
          try { var lts = plugin.getLimboTrackerService(); if (lts != null) lts.record(player, holding, de.tubyoub.velocitypteropower.service.LimboReason.SERVER_START_WAIT, serverName); } catch(Exception ignored) {}
          scheduleDelayedConnect(player, serverName, serverInfo);
          return null;
        }
      }
      // Fallback: deny the switch and queue as before
      player.sendMessage(messagesManager.prefixed(key, "server", serverName));
      event.setResult(ServerPreConnectEvent.ServerResult.denied());
      logger.debug(
          "Server {} is already starting. Denying connection for {}.",
          serverName,
          player.getUsername());
      // Queue this player for automatic connection when the server is online
      scheduleDelayedConnect(player, serverName, serverInfo);
      return null;
    }

    if (!rateLimitTracker.canMakeRequest()) {
      logger.warn(
          "Cannot start server {} ({}) for {} due to rate limiting.",
          serverName,
          serverId,
          player.getUsername());
      rejectConnection(event, player, messagesManager.prefixed(MessageKey.CONNECT_ERROR_RATE_LIMITED));
      return null;
    }

    // Enforce maximum concurrent online servers (excluding exempt), unless bypassed
    int maxOnline = configurationManager.getMaxOnlineServers();
    boolean hasBypass = configurationManager.isMaxOnlineAllowBypass() && player.hasPermission("ptero.maxcap.bypass");
    if (maxOnline > 0 && !hasBypass) {
      java.util.Set<String> exempt = new java.util.HashSet<>(configurationManager.getMaxOnlineExemptList());
      // Optionally exclude lobbies/limbos from the cap based on config
      if (!configurationManager.isCountLobbiesInMaxOnline()) {
        java.util.List<String> lobbies = configurationManager.getBalancerLobbies();
        int use = Math.max(0, configurationManager.getBalancerLobbiesToUse());
        if (lobbies != null && !lobbies.isEmpty()) {
          if (use > 0 && use < lobbies.size()) {
            exempt.addAll(lobbies.subList(0, use));
          } else {
            exempt.addAll(lobbies);
          }
        }
      }
      if (!configurationManager.isCountLimbosInMaxOnline()) {
        java.util.List<String> limbos = configurationManager.getBalancerLimbos();
        if (limbos != null) exempt.addAll(limbos);
      }
      if (!exempt.contains(serverName)) {
        int onlineCount = plugin.getServerLifecycleManager().countOnlineServersExcluding(exempt);
        int effectiveCap = Math.max(0, maxOnline - configurationManager.getMaxOnlineReservations());
        if (onlineCount >= effectiveCap && onlineCount != -1) {
          if (configurationManager.isQueueWhenMaxOnline()) {
            if (configuration) return holdConfiguration(event, player, serverName, serverInfo);
            if (tryVirtualHolding(event, player, serverName, serverInfo,
                MessageKey.CONNECT_CAPACITY_QUEUED)) return null;
            player.sendMessage(
                messagesManager.prefixed(
                    MessageKey.CONNECT_CAPACITY_QUEUED, "server", serverName));
            event.setResult(ServerPreConnectEvent.ServerResult.denied());
            scheduleDelayedConnect(player, serverName, serverInfo);
            return null;
          }
          rejectConnection(event, player, messagesManager.prefixed(
              MessageKey.CONNECT_MAX_ONLINE_REACHED, "max", String.valueOf(maxOnline)));
          return null;
        }
      }
    }

    if (releaseStaleStartingState(serverName, serverId)) {
      logger.info("Previous start of '{}' was abandoned (panel reports offline). Starting again.", serverName);
    }
    // Claim the start atomically, including against the capacity watcher.
    if (claimStartingState(serverName, player.getUniqueId())) {
      logger.info(
          "Attempting to start server '{}' ({}) for player {}",
          serverName,
          serverId,
          player.getUsername());
      playerCooldowns.put(player.getUniqueId(), System.currentTimeMillis());
      if (plugin.getServerLifecycleManager() != null) {
        plugin.getServerLifecycleManager().cancelScheduledShutdown(serverName, "cold start requested by " + player.getUsername());
      }
      submitPlayerPowerStart(serverId);
      plugin.recordServerStartSignalSent();
      try {
        if (plugin.getServerGroupService() != null) {
          plugin.getServerGroupService().startLinkedPeers(serverName);
        }
      } catch (Exception ignored) {}
      scheduleInitialIdleCheck(serverName, serverId);
    }

    if (configuration) return holdConfiguration(event, player, serverName, serverInfo);
    if (tryVirtualHolding(event, player, serverName, serverInfo)) return null;
    boolean useLimbo = configurationManager.isSendToLimboOnStart();
    Optional<RegisteredServer> holdingOpt = useLimbo ? findHoldingServer() : Optional.empty();

    if (useLimbo && holdingOpt.isPresent()) {
      RegisteredServer holdingServer = holdingOpt.get();
      // If the player is already on the selected holding server, avoid re-sending them there
      boolean alreadyOnHolding = event.getPreviousServer() != null && event.getPreviousServer().equals(holdingServer);
      if (alreadyOnHolding) {
        logger.debug("Player {} is already on holding '{}'. Keeping them there while '{}' starts.",
            player.getUsername(), holdingServer.getServerInfo().getName(), serverName);
        // Do not change the server; just deny the switch and keep the player where they are
        {
          UUID initiator = startInitiators.get(serverName);
          MessageKey key = (initiator != null && initiator.equals(player.getUniqueId()))
              ? MessageKey.CONNECT_SERVER_STARTING_INITIATOR
              : MessageKey.CONNECT_SERVER_STARTING;
          player.sendMessage(messagesManager.prefixed(key, "server", serverName));
        }
        event.setResult(ServerPreConnectEvent.ServerResult.denied());
        scheduleDelayedConnect(player, serverName, serverInfo);
      } else {
        logger.info(
            "Redirecting player {} to holding server '{}' while server '{}' starts.",
            player.getUsername(),
            holdingServer.getServerInfo().getName(),
            serverName);
        player.sendMessage(
            messagesManager.prefixed(
                MessageKey.CONNECT_REDIRECTING_TO_LIMBO,
                "server",
                serverName,
                "limbo",
                holdingServer.getServerInfo().getName()));
        event.setResult(ServerPreConnectEvent.ServerResult.allowed(holdingServer));
        // Track limbo/holding placement
        try { var lts = plugin.getLimboTrackerService(); if (lts != null) lts.record(player, holdingServer, de.tubyoub.velocitypteropower.service.LimboReason.SERVER_START_WAIT, serverName); } catch(Exception ignored) {}
        scheduleDelayedConnect(player, serverName, serverInfo);
      }
    } else {
      String baseMsgKey = MessageKey.CONNECT_STARTING_SERVER_DISCONNECT.getPath();
      if (event.getPreviousServer() == null) {
        // Forced-host join case. Consult forcedHostOfflineBehavior to avoid disconnecting if possible.
        var behavior = configurationManager.getForcedHostOfflineBehavior();

        Optional<RegisteredServer> forcedHostHolding = Optional.empty();
        try {
          if (plugin.getLobbyBalancerManager() != null) {
            switch (behavior) {
              case LOBBY_OR_LIMBO -> {
                forcedHostHolding = plugin.getLobbyBalancerManager().pickHoldingServer();
              }
              case LIMBO_ONLY -> {
                // pickHoldingServer() prefers lobbies, so ask for a limbo directly
                forcedHostHolding = plugin.getLobbyBalancerManager().pickLimbo();
              }
              case DISCONNECT -> { /* fall through to disconnect below */ }
            }
          }
        } catch (Exception ex) {
          logger.debug("Holding selection failed: {}", ex.toString());
        }

        if (forcedHostHolding.isPresent()) {
          RegisteredServer holding = forcedHostHolding.get();
          logger.info("Forced-host: redirecting {} to holding '{}' while '{}' starts.",
              player.getUsername(), holding.getServerInfo().getName(), serverName);

          // Inform and queue
          player.sendMessage(messagesManager.prefixed(
              MessageKey.CONNECT_SERVER_STARTING, "server", serverName));

          event.setResult(ServerPreConnectEvent.ServerResult.allowed(holding));
          scheduleDelayedConnect(player, serverName, serverInfo);
          return null;
        }

        logger.info(
            "Forced-host: no holding available. Disconnecting {} while '{}' starts.",
            player.getUsername(),
            serverName);
        player.disconnect(messagesManager.prefixed(baseMsgKey, "server", serverName));
      } else {
        player.sendMessage(messagesManager.prefixed(baseMsgKey, "server", serverName));
        scheduleDelayedConnect(player, serverName, serverInfo);
      }
      event.setResult(ServerPreConnectEvent.ServerResult.denied());
    }
    return null;
  }

  private Optional<RegisteredServer> findValidLimboServer() {
    try {
      if (plugin.getLobbyBalancerManager() != null) {
        return plugin.getLobbyBalancerManager().pickLimbo();
      }
    } catch (Exception ex) {
      logger.debug("Balancer limbo selection failed: {}", ex.toString());
    }
    return Optional.empty();
  }

  /** Prefer limbo; if none is reachable, fall back to a configured lobby. */
  private Optional<RegisteredServer> findHoldingServer() {
    Optional<RegisteredServer> limbo = findValidLimboServer();
    if (limbo.isPresent()) {
      return limbo;
    }
    try {
      if (plugin.getLobbyBalancerManager() != null) {
        return plugin.getLobbyBalancerManager().pickLobby();
      }
    } catch (Exception ex) {
      logger.debug("Balancer lobby fallback failed: {}", ex.toString());
    }
    return Optional.empty();
  }

  /** Deny a cold-start request without leaving an initial login waiting for a backend. */
  private void rejectConnection(ServerPreConnectEvent event, Player player, Component reason) {
    event.setResult(ServerPreConnectEvent.ServerResult.denied());
    if (event.getPreviousServer() == null && player.getCurrentServer().isEmpty()) {
      player.disconnect(reason);
    } else {
      player.sendMessage(reason);
    }
  }

  private void handleMaintenanceBlocked(
      ServerPreConnectEvent event, Player player, String serverName, String detail) {
    String detailText = detail == null ? "" : detail;
    Optional<RegisteredServer> limboOpt = findValidLimboServer();
    if (limboOpt.isEmpty()) {
      rejectConnection(event, player, messagesManager.prefixed(
          MessageKey.CONNECT_MAINTENANCE_BLOCKED, "detail", detailText));
      return;
    }
    RegisteredServer limbo = limboOpt.get();
    boolean alreadyOnLimbo =
        event.getPreviousServer() != null && event.getPreviousServer().equals(limbo);
    if (alreadyOnLimbo) {
      player.sendMessage(
          messagesManager.prefixed(
              MessageKey.CONNECT_MAINTENANCE_BLOCKED, "detail", detailText));
      event.setResult(ServerPreConnectEvent.ServerResult.denied());
    } else {
      player.sendMessage(
          messagesManager.prefixed(
              MessageKey.CONNECT_REDIRECTING_TO_LIMBO,
              "server",
              serverName,
              "limbo",
              limbo.getServerInfo().getName()));
      event.setResult(ServerPreConnectEvent.ServerResult.allowed(limbo));
    }
    try {
      var lts = plugin.getLimboTrackerService();
      if (lts != null) {
        lts.record(player, limbo, LimboReason.MAINTENANCE_WAIT, serverName);
      }
    } catch (Exception ignored) {}
  }

  private static String plainText(Component component) {
    try {
      return PlainTextComponentSerializer.plainText().serialize(component);
    } catch (Exception e) {
      return String.valueOf(component);
    }
  }

  private static boolean isBlankReason(Component reason) {
    if (reason == null) return true;
    try {
      String plain = PlainTextComponentSerializer.plainText().serialize(reason).trim();
      return plain.isEmpty();
    } catch (Exception e) {
      return false;
    }
  }

  private void scheduleDelayedConnect(
    Player player, String targetServerName, PteroServerInfo targetServerInfo) {
    UUID playerId = player.getUniqueId();
    // Remove player from any OTHER server's wait queue so switching targets
    // doesn't leave an earlier server pulling them away later.
    for (Map.Entry<String, Set<UUID>> entry : waitingPlayers.entrySet()) {
      if (!entry.getKey().equalsIgnoreCase(targetServerName)
          && entry.getValue().remove(playerId)) {
        clearStartingStateIfEmpty(entry.getKey());
      }
    }
    PendingConnect existingPending = pendingConnects.get(playerId);
    if (existingPending != null && !existingPending.serverName.equalsIgnoreCase(targetServerName)) {
      existingPending.cancelled = true;
      pendingConnects.remove(playerId, existingPending);
    }
    waitingPlayers.compute(targetServerName, (name, current) -> {
      Set<UUID> queue = current == null ? ConcurrentHashMap.newKeySet() : current;
      queue.add(playerId);
      return queue;
    });
    if (configurationManager.isPersistentQueueEnabled() && plugin.getPersistentQueueService() != null) {
      plugin.getPersistentQueueService().remember(playerId, targetServerName);
    }
    ensureServerStartupWatcher(targetServerName, targetServerInfo);
  }

  private void ensureServerStartupWatcher(String targetServerName, PteroServerInfo targetServerInfo) {
    if (!activeStartupWatchers.add(targetServerName)) {
      return;
    }

    long initialDelay = configurationManager.getStartupInitialCheckDelay();
    long checkInterval = configurationManager.resolvePollInterval(targetServerInfo);
    long settleSeconds = Math.max(0, targetServerInfo.getJoinDelay());
    long timeoutSeconds = configurationManager.resolveStartupTimeout(targetServerInfo);
    long deadlineMs = System.currentTimeMillis() + (initialDelay + timeoutSeconds) * 1000L;
    startupWatcherDeadlines.put(targetServerName, deadlineMs);

    proxyServer
        .getScheduler()
        .buildTask(
            plugin,
            new Runnable() {
              @Override
              public void run() {
                Set<UUID> waiting = waitingPlayers.get(targetServerName);
                if (waiting == null || waiting.isEmpty()) {
                  finishStartupWatcher(targetServerName, targetServerInfo);
                  return;
                }

                pruneInactiveWaiters(targetServerName, waiting);
                if (waiting.isEmpty()) {
                  clearStartingStateIfEmpty(targetServerName);
                  finishStartupWatcher(targetServerName, targetServerInfo);
                  return;
                }

                if (System.currentTimeMillis() >= deadlineMs) {
                  handleStartupTimeout(targetServerName, waiting);
                  return;
                }

                // A start stopped from outside (panel/admin) leaves a stale 'starting' flag
                if (releaseStaleStartingState(targetServerName, targetServerInfo.getServerId())) {
                  logger.info("Start of '{}' was abandoned (panel reports offline). Retrying for waiters.", targetServerName);
                }
                // Capacity-queued: try to send START once a slot is available
                if (!startingServers.contains(targetServerName)
                    && !apiClient.isServerOnline(targetServerName, targetServerInfo.getServerId())) {
                  if (tryStartWhenCapacityAllows(targetServerName, targetServerInfo)) {
                    logger.info(
                        "Capacity slot freed — starting '{}' for {} waiter(s).",
                        targetServerName,
                        waiting.size());
                  }
                }

                if (apiClient.isServerOnline(targetServerName, targetServerInfo.getServerId())) {
                  logger.info(
                      "Server {} is now online. Settling {}s before connecting {} waiting player(s).",
                      targetServerName,
                      settleSeconds,
                      waiting.size());
                  settlingServers.add(targetServerName);
                  Runnable connectAll = () -> {
                    settlingServers.remove(targetServerName);
                    Set<UUID> stillWaiting = waitingPlayers.get(targetServerName);
                    if (stillWaiting == null || stillWaiting.isEmpty()) {
                      finishStartupWatcher(targetServerName, targetServerInfo);
                      return;
                    }
                    // Re-verify after settle
                    if (!apiClient.isServerOnline(targetServerName, targetServerInfo.getServerId())) {
                      logger.info(
                          "Server {} failed re-verify after settle. Resuming poll.",
                          targetServerName);
                      synchronized (configurationHolding) {
                        startupWatcherDeadlines.remove(targetServerName);
                        activeStartupWatchers.remove(targetServerName);
                        ensureServerStartupWatcher(targetServerName, targetServerInfo);
                      }
                      return;
                    }
                    logger.info(
                        "Server {} ready after settle. Connecting {} waiting player(s).",
                        targetServerName,
                        stillWaiting.size());
                    for (UUID playerId : new HashSet<>(stillWaiting)) {
                      proxyServer.getPlayer(playerId).ifPresent(p ->
                          connectPlayerToServer(p, targetServerName, true));
                    }
                    finishStartupWatcher(targetServerName, targetServerInfo);
                  };
                  if (settleSeconds <= 0) {
                    connectAll.run();
                  } else {
                    proxyServer
                        .getScheduler()
                        .buildTask(plugin, connectAll)
                        .delay(settleSeconds, TimeUnit.SECONDS)
                        .schedule();
                  }
                  return;
                }

                long remaining = Math.max(0, (deadlineMs - System.currentTimeMillis()) / 1000L);
                logger.debug(
                    "Server {} not online yet. Rescheduling shared check ({}s remaining).",
                    targetServerName,
                    remaining);
                proxyServer
                    .getScheduler()
                    .buildTask(plugin, this)
                    .delay(checkInterval, TimeUnit.SECONDS)
                    .schedule();
              }
            })
        .delay(initialDelay, TimeUnit.SECONDS)
        .schedule();
  }

  private void finishStartupWatcher(String target, PteroServerInfo info) {
    synchronized (configurationHolding) {
      startupWatcherDeadlines.remove(target);
      settlingServers.remove(target);
      activeStartupWatchers.remove(target);
      // A hold can be enqueued while the previous watcher is dispatching
      // its snapshot. Do not strand a newly registered configuration waiter.
      Set<UUID> remaining = waitingPlayers.get(target);
      if (remaining != null && remaining.stream().anyMatch(id ->
          proxyServer.getPlayer(id).map(p -> configurationHolding.isWaiting(p, target)).orElse(false))) {
        ensureServerStartupWatcher(target, info);
      }
    }
  }

  private void handleStartupTimeout(String targetServerName, Set<UUID> waiting) {
    synchronized (configurationHolding) {
      handleStartupTimeoutLocked(targetServerName, waiting);
    }
  }

  private void handleStartupTimeoutLocked(String targetServerName, Set<UUID> waiting) {
    UUID observedGeneration;
    synchronized (startingServers) {
      observedGeneration = plugin.getStartingServerGenerations().get(targetServerName);
    }
    logger.error(
        "Server {} did not come online within the expected time. Cancelling connect tasks for {} player(s).",
        targetServerName,
        waiting.size());
    long timeoutSec = configurationManager.resolveStartupTimeout(serverInfoMap.get(targetServerName));
    for (UUID playerId : new HashSet<>(waiting)) {
      Player currentPlayer = proxyServer.getPlayer(playerId).orElse(null);
      if (currentPlayer != null) {
        var session = configurationHolding.find(currentPlayer);
        if (session != null && session.target().equalsIgnoreCase(targetServerName)) {
          configurationHolding.cancel(session, messagesManager.prefixed(MessageKey.CONNECT_START_TIMEOUT,
              "server", targetServerName, "seconds", String.valueOf(timeoutSec)));
          continue;
        }
      }
      proxyServer
          .getPlayer(playerId)
          .ifPresent(
              p ->
                  p.sendMessage(
                      messagesManager.prefixed(
                          MessageKey.CONNECT_START_TIMEOUT,
                          "server", targetServerName,
                          "seconds", String.valueOf(timeoutSec))));
      PendingConnect pending = pendingConnects.get(playerId);
      if (pending != null && pending.serverName.equalsIgnoreCase(targetServerName)) {
        pending.cancelled = true;
        pendingConnects.remove(playerId, pending);
      }
      var coordinator = virtualLimbo;
      if (coordinator != null) {
        Player timedOutPlayer = proxyServer.getPlayer(playerId).orElse(null);
        coordinator.find(playerId)
            .filter(session -> session.ticket().target().equalsIgnoreCase(targetServerName))
            .ifPresent(session -> {
              try {
                if (!coordinator.cancel(session.ticket())) return;
              } catch (RuntimeException failure) {
                logger.warn("Virtual holding timeout cleanup failed for {}: {}", playerId, failure.toString());
              }
              // Avoid touching a replacement session or a different connection.
              if (coordinator.find(playerId).isPresent()
                  || proxyServer.getPlayer(playerId).orElse(null) != timedOutPlayer) return;
              autoConnectTargets.remove(playerId, targetServerName);
              softRequeueAttempts.remove(playerId);
              if (plugin.getPersistentQueueService() != null) {
                var persisted = plugin.getPersistentQueueService().get(playerId);
                if (persisted != null && targetServerName.equalsIgnoreCase(persisted.targetServer)) {
                  plugin.getPersistentQueueService().clear(playerId);
                }
              }
              if (timedOutPlayer != null && timedOutPlayer.isActive()) {
                timedOutPlayer.disconnect(messagesManager.prefixed(MessageKey.CONNECT_START_TIMEOUT,
                    "server", targetServerName, "seconds", String.valueOf(timeoutSec)));
              }
            });
      }
    }
    waiting.clear();
    activeStartupWatchers.remove(targetServerName);
    startupWatcherDeadlines.remove(targetServerName);
    settlingServers.remove(targetServerName);
    if (configurationManager.getStartupTimeoutPolicy()
        == ConfigurationManager.StartupTimeoutPolicy.KEEP_STARTING) {
      waitingPlayers.remove(targetServerName, waiting);
      // leave startingServers so players can re-queue without a full cold start
    } else {
      // Explicit timeout cancellation retains the original CANCEL policy.
      // Acquire the startup monitor before the queue-map computation.
      // Never acquire the startup monitor from inside a queue-map callback.
      synchronized (startingServers) {
        waitingPlayers.compute(targetServerName, (name, current) -> {
          // The last Configuration Holding completion may already have removed
          // this empty queue. Do not leave a CANCEL start claim behind in that case.
          // A replacement nonempty queue or a new generation is still protected.
          if (current != null && (current != waiting || !current.isEmpty())) return current;
          releaseObservedStartingState(name, observedGeneration);
          return null;
        });
      }
    }
  }

  /**
   * True when a START was sent a while ago but live panel state (WebSocket cache) says the
   * server is offline again — e.g. stopped from the panel mid-boot.
   */
  private void releaseStartingState(String serverName) {
    synchronized (startingServers) {
      startInitiators.remove(serverName);
      plugin.getStartingServerGenerations().remove(serverName);
      plugin.getStartingServersSince().remove(serverName);
      startingServers.remove(serverName);
    }
  }

  /** Do not release a replacement start after delayed timeout cleanup. */
  private boolean releaseObservedStartingState(String serverName, UUID observedGeneration) {
    synchronized (startingServers) {
      if (!startingServers.contains(serverName)
          || !java.util.Objects.equals(plugin.getStartingServerGenerations().get(serverName),
              observedGeneration)) return false;
      releaseStartingState(serverName);
      return true;
    }
  }

  private boolean releaseStaleStartingState(String serverName, String serverId) {
    synchronized (startingServers) {
      if (!startingServers.contains(serverName) || !isStaleStart(serverName, serverId)) return false;
      releaseStartingState(serverName);
      return true;
    }
  }

  private boolean isStaleStart(String serverName, String serverId) {
    Long since = plugin.getStartingServersSince().get(serverName);
    long graceMs = Math.max(10, configurationManager.getStartupInitialCheckDelay()) * 1000L;
    if (since == null || System.currentTimeMillis() - since < graceMs) {
      return false;
    }
    try {
      var cache = plugin.getServerStateCache();
      return cache != null
          && cache.getFreshState(serverId) == de.tubyoub.velocitypteropower.service.ServerStateCache.State.OFFLINE;
    } catch (Exception e) {
      return false;
    }
  }

  private boolean tryStartWhenCapacityAllows(String serverName, PteroServerInfo serverInfo) {
    if (plugin.getMaintenanceCoordinator() != null
        && plugin.getMaintenanceCoordinator().isBlocked(serverName)) {
      return false;
    }
    if (!rateLimitTracker.canMakeRequest()) {
      return false;
    }
    int maxOnline = configurationManager.getMaxOnlineServers();
    if (maxOnline > 0) {
      java.util.Set<String> exempt = new java.util.HashSet<>(configurationManager.getMaxOnlineExemptList());
      if (!configurationManager.isCountLobbiesInMaxOnline()) {
        java.util.List<String> lobbies = configurationManager.getBalancerLobbies();
        int use = Math.max(0, configurationManager.getBalancerLobbiesToUse());
        if (lobbies != null && !lobbies.isEmpty()) {
          if (use > 0 && use < lobbies.size()) exempt.addAll(lobbies.subList(0, use));
          else exempt.addAll(lobbies);
        }
      }
      if (!configurationManager.isCountLimbosInMaxOnline()) {
        java.util.List<String> limbos = configurationManager.getBalancerLimbos();
        if (limbos != null) exempt.addAll(limbos);
      }
      if (!exempt.contains(serverName)) {
        int onlineCount = plugin.getServerLifecycleManager().countOnlineServersExcluding(exempt);
        int effectiveCap = Math.max(0, maxOnline - configurationManager.getMaxOnlineReservations());
        if (onlineCount >= effectiveCap && onlineCount != -1) {
          return false;
        }
      }
    }
    if (!claimStartingState(serverName, null)) {
      return false;
    }
    if (plugin.getServerLifecycleManager() != null) {
      plugin.getServerLifecycleManager().cancelScheduledShutdown(serverName, "queued capacity start");
    }
    submitPlayerPowerStart(serverInfo.getServerId());
    plugin.recordServerStartSignalSent();
    try {
      if (plugin.getServerGroupService() != null) {
        plugin.getServerGroupService().startLinkedPeers(serverName);
      }
    } catch (Exception ignored) {}
    scheduleInitialIdleCheck(serverName, serverInfo.getServerId());
    return true;
  }

  /** Publish the start claim and its metadata under the shared startup lock. */
  private boolean claimStartingState(String serverName, UUID initiator) {
    synchronized (startingServers) {
      if (!startingServers.add(serverName)) return false;
      if (initiator == null) startInitiators.remove(serverName);
      else startInitiators.put(serverName, initiator);
      plugin.getStartingServersSince().put(serverName, System.currentTimeMillis());
      plugin.getStartingServerGenerations().put(serverName, UUID.randomUUID());
      return true;
    }
  }

  /** Cold-start power signals go through the PLAYER lane so BACKGROUND work cannot starve them. */
  private void submitPlayerPowerStart(String serverId) {
    var scheduler = plugin.getPanelRequestScheduler();
    if (scheduler != null) {
      scheduler.submit(
          de.tubyoub.velocitypteropower.util.PanelRequestPriority.PLAYER,
          () -> apiClient.powerServer(serverId, PowerSignal.START));
    } else {
      apiClient.powerServer(serverId, PowerSignal.START);
    }
  }

  private void pruneInactiveWaiters(String targetServerName, Set<UUID> waiting) {
    synchronized (configurationHolding) {
      pruneInactiveWaitersLocked(targetServerName, waiting);
    }
  }

  private void pruneInactiveWaitersLocked(String targetServerName, Set<UUID> waiting) {
    for (UUID playerId : new HashSet<>(waiting)) {
      Optional<Player> playerOpt = proxyServer.getPlayer(playerId);
      if (playerOpt.isEmpty()) {
        waiting.remove(playerId);
        pendingConnects.remove(playerId);
        continue;
      }
      Player player = playerOpt.get();
      if (player.isActive() && (hasVirtualWaiter(playerId, targetServerName)
          || configurationHolding.isWaiting(player, targetServerName))) {
        continue;
      }
      if (!player.isActive() || player.getCurrentServer().isEmpty()) {
        logger.info(
            "Player {} disconnected or left limbo while waiting for {}. Cancelling connect task.",
            player.getUsername(),
            targetServerName);
        waiting.remove(playerId);
        pendingConnects.remove(playerId);
        try {
          player.sendMessage(
              messagesManager.prefixed(
                  MessageKey.CONNECT_QUEUE_CANCELLED, "server", targetServerName));
        } catch (Exception ignored) {}
        continue;
      }
      String currentName =
          player.getCurrentServer().map(cs -> cs.getServer().getServerInfo().getName()).orElse("");
      java.util.Set<String> limbos = new java.util.HashSet<>(configurationManager.getBalancerLimbos());
      java.util.Set<String> lobbies = new java.util.HashSet<>(configurationManager.getBalancerLobbies());
      boolean onHolding = limbos.contains(currentName) || lobbies.contains(currentName);
      boolean onTarget = currentName.equalsIgnoreCase(targetServerName);
      if (!onHolding && !onTarget) {
        logger.info(
            "Player {} moved to '{}' while waiting for '{}'. Not a lobby/limbo/target — cancelling their auto-connect.",
            player.getUsername(),
            currentName,
            targetServerName);
        waiting.remove(playerId);
        pendingConnects.remove(playerId);
        player.sendMessage(
            messagesManager.prefixed(
                MessageKey.CONNECT_QUEUE_CANCELLED, "server", targetServerName));
      }
    }
    if (waiting.isEmpty()) {
      clearStartingStateIfEmpty(targetServerName);
    }
  }

  private void clearStartingStateIfEmpty(String serverName) {
    Set<UUID> waiting = waitingPlayers.get(serverName);
    if (waiting != null && !waiting.isEmpty()) {
      return;
    }
    // An empty queue does not prove that an already submitted START has ended.
    // Keep the start claim until the online/stale-state checks or periodic sweep
    // release it. A new waiter may arrive while the panel is still starting.
    if (waiting != null) {
      waitingPlayers.computeIfPresent(serverName,
          (name, current) -> current == waiting && current.isEmpty() ? null : current);
    }
  }

  private void removeWaitingPlayer(UUID playerId, String serverName) {
    Set<UUID> waiting = waitingPlayers.get(serverName);
    if (waiting != null) {
      waiting.remove(playerId);
    }
    clearStartingStateIfEmpty(serverName);
    // A late cleanup for one target must not clear another target's queue.
    boolean waitingElsewhere = waitingPlayers.entrySet().stream()
        .anyMatch(entry -> !entry.getKey().equalsIgnoreCase(serverName)
            && entry.getValue().contains(playerId));
    PendingConnect pending = pendingConnects.get(playerId);
    if (waitingElsewhere || (pending != null && !pending.serverName.equalsIgnoreCase(serverName))) {
      return;
    }
    softRequeueAttempts.remove(playerId);
    if (plugin.getPersistentQueueService() != null) {
      var persisted = plugin.getPersistentQueueService().get(playerId);
      if (persisted != null && serverName.equalsIgnoreCase(persisted.targetServer)) {
        plugin.getPersistentQueueService().clear(playerId);
      }
    }
  }

  /** A transfer request alone is not proof of a successful backend join. */
  @Subscribe
  public void onVirtualBackendConnected(com.velocitypowered.api.event.player.ServerPostConnectEvent event) {
    Player player = event.getPlayer();
    var connected = player.getCurrentServer().orElse(null);
    if (connected != null) {
      String actual = connected.getServerInfo().getName();
      confirmCoordinatedDispatch(player, actual);
      ConfigurationDispatch dispatch = configurationDispatches.get(player.getUniqueId());
      if (dispatch != null && dispatch.owner() == player
          && configurationDispatches.remove(player.getUniqueId(), dispatch)) {
        if (dispatch.target().equalsIgnoreCase(actual)) {
          joinedSinceColdStart.add(actual);
          removeWaitingPlayer(player.getUniqueId(), actual);
          logger.info("Confirmed configuration holding transfer for {} to {}.", player.getUsername(), actual);
        }
      }
    }
    var coordinator = virtualLimbo;
    if (coordinator == null) return;
    if (!player.isActive() || proxyServer.getPlayer(player.getUniqueId()).orElse(null) != player) return;
    var session = coordinator.find(player).orElse(null);
    if (session == null) return;
    var current = player.getCurrentServer().orElse(null);
    if (current == null) return;
    String target = current.getServerInfo().getName();
    if (!coordinator.confirm(session.ticket(), target)) return;
    joinedSinceColdStart.add(target);
    PendingConnect pending = pendingConnects.get(player.getUniqueId());
    if (pending != null && pending.serverName.equalsIgnoreCase(target)) {
      pending.cancelled = true;
      pendingConnects.remove(player.getUniqueId(), pending);
    }
    autoConnectTargets.remove(player.getUniqueId(), target);
    removeWaitingPlayer(player.getUniqueId(), session.ticket().target());
    logger.info("Confirmed virtual holding transfer for {} to {}.", player.getUsername(), target);
  }

  private void connectPlayerToServer(Player player, String serverName) {
    connectPlayerToServer(player, serverName, false);
  }

  private void connectPlayerToServer(Player player, String serverName, boolean fromStartupWait) {
    Player registered = proxyServer.getPlayer(player.getUniqueId()).orElse(null);
    if (registered != null && registered != player) return;
    if (!player.isActive()) {
      cancelPendingConnect(player);
      return;
    }

    var configurationSession = configurationHolding.find(player);
    if (configurationSession != null) {
      if (!configurationSession.target().equalsIgnoreCase(serverName)) return;
      var maintenance = plugin.getMaintenanceCoordinator();
      var whitelist = plugin.getWhitelistManager();
      if (configurationManager.getInitialHoldingMode(serverName) != InitialHoldingMode.CONFIGURATION
          || proxyServer.getServer(serverName).isEmpty()
          || !hasVirtualPostLoginAdmission(player)
          || (maintenance != null && maintenance.isBlocked(player, serverName))
          || (whitelist != null && !whitelist.isPlayerWhitelisted(serverName, player.getUsername()))) {
        configurationHolding.cancel(configurationSession,
            Component.text("Access to the requested server changed. Please reconnect."));
      } else {
        configurationHolding.ready(configurationSession);
      }
      return;
    }
    ConfigurationDispatch dispatch = configurationDispatches.get(player.getUniqueId());
    if (dispatch != null && dispatch.owner() == player) return;
    if (player.getProtocolState() == ProtocolState.CONFIGURATION
        && player.getCurrentServer().isEmpty()
        && configurationManager.getInitialHoldingMode(serverName) == InitialHoldingMode.CONFIGURATION) return;

    PendingConnect pending =
        pendingConnects.compute(
            player.getUniqueId(),
            (id, existing) -> {
              if (existing != null
                  && existing.owner == player
                  && !existing.cancelled
                  && existing.serverName.equals(serverName)) {
                return existing;
              }
              return new PendingConnect(player, serverName, fromStartupWait);
            });
    if (pending.cancelled || !pending.serverName.equals(serverName)) {
      return;
    }

    Optional<RegisteredServer> serverOpt = proxyServer.getServer(serverName);

    if (serverOpt.isEmpty()) {
      logger.error(
          "Cannot connect player {}: Server '{}' not found/registered in Velocity.",
          player.getUsername(),
          serverName);
      player.sendMessage(
          messagesManager.prefixed(
              MessageKey.CONNECT_TARGET_SERVER_NOT_FOUND, "server", serverName));
      pendingConnects.remove(player.getUniqueId());
      removeWaitingPlayer(player.getUniqueId(), serverName);
      return;
    }

    RegisteredServer targetServer = serverOpt.get();

    // Permissions may have changed while the backend was starting.
    var maintenance = plugin.getMaintenanceCoordinator();
    var whitelist = plugin.getWhitelistManager();
    boolean maintenanceBlocked = maintenance != null && maintenance.isBlocked(player, serverName);
    boolean whitelistBlocked = whitelist != null
        && !whitelist.isPlayerWhitelisted(serverName, player.getUsername());
    if (maintenanceBlocked || whitelistBlocked) {
      if (!pendingConnects.remove(player.getUniqueId(), pending)) return;
      pending.cancelled = true;
      autoConnectTargets.remove(player.getUniqueId(), serverName);
      removeWaitingPlayer(player.getUniqueId(), serverName);
      if (player.isActive()) {
        player.sendMessage(maintenanceBlocked
            ? messagesManager.prefixed(MessageKey.CONNECT_MAINTENANCE_BLOCKED, "detail", "")
            : messagesManager.prefixed(MessageKey.CONNECT_NOT_WHITELISTED));
      }
      var holding = virtualLimbo;
      if (holding != null) {
        var session = holding.find(player).orElse(null);
        if (session != null && session.ticket().target().equalsIgnoreCase(serverName)) {
          holding.cancel(session.ticket());
        }
      }
      return;
    }

    // Virtual players have no current backend; use the gateway rather than
    // the ordinary Velocity connection path. Completion is confirmed separately.
    var coordinator = virtualLimbo;
    if (coordinator != null) {
      var virtualSession = coordinator.find(player).orElse(null);
      if (virtualSession == null && coordinator.find(player.getUniqueId()).isPresent()) return;
      if (virtualSession != null) {
        var ticket = virtualSession.ticket();
        if (!ticket.target().equalsIgnoreCase(serverName)) return;
        if (virtualSession.state() ==
            de.tubyoub.velocitypteropower.service.VirtualLimboSessions.State.TRANSFERRING) return;
        if (virtualSession.state() ==
            de.tubyoub.velocitypteropower.service.VirtualLimboSessions.State.ENTERING) {
          proxyServer.getScheduler().buildTask(plugin, () -> {
            if (coordinator.find(player).map(s -> s.ticket().equals(ticket)).orElse(false)) {
              connectPlayerToServer(player, serverName, fromStartupWait);
            }
          }).delay(CONNECT_RETRY_DELAY_SECONDS, TimeUnit.SECONDS).schedule();
          return;
        }
        try {
          pending.transferRequested = true;
          if (coordinator.transfer(player, targetServer)) {
            logger.info("Requested virtual holding transfer for {} to {}.", player.getUsername(), serverName);
            proxyServer.getScheduler().buildTask(plugin, () -> {
              if (!coordinator.expireTransfer(ticket)) return;
              pending.cancelled = true;
              pendingConnects.remove(player.getUniqueId(), pending);
              if (proxyServer.getPlayer(player.getUniqueId()).orElse(null) != player
                  || coordinator.find(player.getUniqueId()).isPresent()
                  || pendingConnects.containsKey(player.getUniqueId())) return;
              autoConnectTargets.remove(player.getUniqueId(), serverName);
              removeWaitingPlayer(player.getUniqueId(), serverName);
              // The backend may have connected before its post-connect event was delivered.
              if (player.getCurrentServer().map(cs -> cs.getServer().equals(targetServer)).orElse(false)) {
                joinedSinceColdStart.add(serverName);
                return;
              }
              logger.warn("Virtual holding transfer timed out for {} to {}.", player.getUsername(), serverName);
              if (player.isActive()
                  && proxyServer.getPlayer(player.getUniqueId()).orElse(null) == player
                  && coordinator.find(player.getUniqueId()).isEmpty()
                  && !pendingConnects.containsKey(player.getUniqueId())) {
                // Recheck the actual backend immediately before disconnecting.
                if (player.getCurrentServer().map(cs -> cs.getServer().equals(targetServer)).orElse(false)) {
                  joinedSinceColdStart.add(serverName);
                  return;
                }
                player.disconnect(Component.text("Timed out connecting to the requested server."));
              }
            }).delay(60, TimeUnit.SECONDS).schedule();
          } else {
            pending.transferRequested = false;
          }
        } catch (RuntimeException failure) {
          logger.warn("Virtual holding transfer failed for {}: {}", player.getUsername(), failure.toString());
          pending.cancelled = true;
          pendingConnects.remove(player.getUniqueId(), pending);
          if (proxyServer.getPlayer(player.getUniqueId()).orElse(null) != player
              || coordinator.find(player.getUniqueId()).isPresent()
              || pendingConnects.containsKey(player.getUniqueId())) return;
          autoConnectTargets.remove(player.getUniqueId(), serverName);
          removeWaitingPlayer(player.getUniqueId(), serverName);
          if (player.isActive()
              && coordinator.find(player.getUniqueId()).isEmpty()
              && !pendingConnects.containsKey(player.getUniqueId())
              && proxyServer.getPlayer(player.getUniqueId()).orElse(null) == player) {
            player.disconnect(Component.text("Unable to connect to the requested server."));
          }
        }
        return;
      }
    }


    if (player
        .getCurrentServer()
        .map(cs -> cs.getServer().equals(targetServer))
        .orElse(false)) {
      logger.debug("Player {} is already connected to {}. No action needed.", player.getUsername(), serverName);
      pendingConnects.remove(player.getUniqueId());
      removeWaitingPlayer(player.getUniqueId(), serverName);
      return;
    }

    ProtocolState state = player.getProtocolState();
    if (player.getCurrentServer().isEmpty() || state != ProtocolState.PLAY) {
      scheduleConnectRetry(player, serverName, pending,
          "player not ready (state=" + state + ", server="
              + player.getCurrentServer().map(cs -> cs.getServerInfo().getName()).orElse("none") + ")");
      return;
    }

    logger.info("Connecting player {} to server {}.", player.getUsername(), serverName);
    logger.debug(
        "Connect request for {}: from={}, state={}, attempt={}, fromStartupWait={}",
        player.getUsername(),
        player.getCurrentServer().map(cs -> cs.getServerInfo().getName()).orElse("none"),
        state,
        pending.retryCount + 1,
        fromStartupWait);
    pending.transferRequested = true;
    autoConnectTargets.put(player.getUniqueId(), serverName);
    player.createConnectionRequest(targetServer).connect().whenComplete((result, throwable) -> {
      // Observe only: a callback is not proof that a coordinated admission can
      // be released. In particular, retries and late post-connect are possible.
      observeCoordinatedConnectionOutcome(player, serverName, result, throwable);
      if (!ownsPendingConnect(player, pending)) return;
      pending.transferRequested = false;
      autoConnectTargets.remove(player.getUniqueId(), serverName);
      if (!player.isActive()) {
        cancelPendingConnect(player);
        return;
      }

      PendingConnect current = pendingConnects.get(player.getUniqueId());
      if (current != pending || !ownsPendingConnect(player, pending)) {
        return;
      }

      if (throwable != null) {
        logger.warn(
            "Connect request for {} -> {} failed with exception: {}",
            player.getUsername(),
            serverName,
            throwable.toString());
        scheduleConnectRetry(player, serverName, current, "exception: " + throwable);
        return;
      }
      if (result == null) {
        scheduleConnectRetry(player, serverName, current, "null result");
        return;
      }

      ConnectionRequestBuilder.Status status = result.getStatus();
      if (status != ConnectionRequestBuilder.Status.SUCCESS) {
        logger.info(
            "Connect result for {} -> {}: {} (reason: {})",
            player.getUsername(),
            serverName,
            status,
            result.getReasonComponent().map(PlayerConnectionHandler::plainText).orElse("none"));
      }
      switch (status) {
        case SUCCESS -> {
          joinedSinceColdStart.add(serverName);
          logger.info("{} moved to {}", player.getUsername(), serverName);
          if (!pendingConnects.remove(player.getUniqueId(), pending)) return;
          removeWaitingPlayer(player.getUniqueId(), serverName);
        }
        case ALREADY_CONNECTED -> {
          joinedSinceColdStart.add(serverName);
          logger.debug("{} was already on {}", player.getUsername(), serverName);
          if (!pendingConnects.remove(player.getUniqueId(), pending)) return;
          removeWaitingPlayer(player.getUniqueId(), serverName);
        }
        case SERVER_DISCONNECTED -> {
          // #26: if the backend provided a kick/deny reason (DiscordSRV, ban, etc.), preserve it
          // and do not soft-requeue / spam reconnects.
          boolean hasBackendReason =
              result.getReasonComponent().isPresent()
                  && !isBlankReason(result.getReasonComponent().get());
          if (hasBackendReason) {
            logger.debug(
                "Connect status for {} to {} was SERVER_DISCONNECTED with backend reason — not retrying.",
                player.getUsername(),
                serverName);
            if (!pendingConnects.remove(player.getUniqueId(), pending)) return;
            removeWaitingPlayer(player.getUniqueId(), serverName);
            return;
          }
          if (trySoftRequeueAfterPrematureKick(player, serverName, current)) {
            return;
          }
          logger.debug(
              "Connect status for {} to {} was SERVER_DISCONNECTED — not retrying (backend message preserved).",
              player.getUsername(),
              serverName);
          if (!pendingConnects.remove(player.getUniqueId(), pending)) return;
          removeWaitingPlayer(player.getUniqueId(), serverName);
        }
        case CONNECTION_IN_PROGRESS -> scheduleConnectRetry(player, serverName, current, status.name());
        default -> {
          logger.debug(
              "Connect status for {} to {} was {} — not retrying.",
              player.getUsername(),
              serverName,
              status);
          if (!pendingConnects.remove(player.getUniqueId(), pending)) return;
          removeWaitingPlayer(player.getUniqueId(), serverName);
        }
      }
    });
  }

  private boolean trySoftRequeueAfterPrematureKick(Player player, String serverName, PendingConnect pending) {
    if (!ownsPendingConnect(player, pending) || !pending.fromStartupWait) {
      return false;
    }
    int grace = configurationManager.getSoftRequeueGraceSeconds();
    int maxSoft = configurationManager.getSoftRequeueMaxAttempts();
    if (grace <= 0 || maxSoft <= 0) {
      return false;
    }
    long ageMs = System.currentTimeMillis() - pending.transferStartedAt;
    if (ageMs > grace * 1000L) {
      return false;
    }
    int attempts = Math.max(pending.softRequeueCount,
        softRequeueAttempts.getOrDefault(player.getUniqueId(), 0));
    if (attempts >= maxSoft) {
      return false;
    }
    PteroServerInfo info = serverInfoMap.get(serverName);
    if (info == null) {
      return false;
    }
    if (!pendingConnects.remove(player.getUniqueId(), pending)) return false;
    pending.softRequeueCount = attempts + 1;
    softRequeueAttempts.put(player.getUniqueId(), pending.softRequeueCount);
    logger.info(
        "Soft-requeueing {} for {} after premature SERVER_DISCONNECTED ({}/{}).",
        player.getUsername(),
        serverName,
        pending.softRequeueCount,
        maxSoft);
    player.sendMessage(
        messagesManager.prefixed(
            MessageKey.CONNECT_SERVER_STARTING, "server", serverName));
    waitingPlayers
        .computeIfAbsent(serverName, k -> ConcurrentHashMap.newKeySet())
        .add(player.getUniqueId());
    settlingServers.add(serverName);
    long settle = Math.max(2, info.getJoinDelay());
    proxyServer
        .getScheduler()
        .buildTask(plugin, () -> {
          settlingServers.remove(serverName);
          if (!player.isActive()) {
            return;
          }
          ensureServerStartupWatcher(serverName, info);
          // If already online, watcher will settle/connect; also nudge if watcher already ended
          if (!activeStartupWatchers.contains(serverName)
              && apiClient.isServerOnline(serverName, info.getServerId())) {
            connectPlayerToServer(player, serverName, true);
          }
        })
        .delay(settle, TimeUnit.SECONDS)
        .schedule();
    return true;
  }

  private void scheduleConnectRetry(Player player, String serverName, PendingConnect pending, String reason) {
    if (!player.isActive()) {
      cancelPendingConnect(player);
      return;
    }
    if (!ownsPendingConnect(player, pending)) return;
    pending.retryCount++;
    if (pending.retryCount > MAX_CONNECT_RETRIES) {
      logger.warn(
          "Connect to {} for {} failed after {} attempts ({}). Giving up.",
          serverName,
          player.getUsername(),
          MAX_CONNECT_RETRIES,
          reason);
      if (!pendingConnects.remove(player.getUniqueId(), pending)) return;
      removeWaitingPlayer(player.getUniqueId(), serverName);
      return;
    }
    logger.info(
        "Connect to {} for {} not completed ({}). Retrying in {}s ({}/{}).",
        serverName,
        player.getUsername(),
        reason,
        CONNECT_RETRY_DELAY_SECONDS,
        pending.retryCount,
        MAX_CONNECT_RETRIES);
    proxyServer
        .getScheduler()
        .buildTask(plugin, () -> {
          if (ownsPendingConnect(player, pending)) {
            connectPlayerToServer(player, serverName, pending.fromStartupWait);
          }
        })
        .delay(CONNECT_RETRY_DELAY_SECONDS, java.util.concurrent.TimeUnit.SECONDS)
        .schedule();
  }

  private boolean ownsPendingConnect(Player player, PendingConnect pending) {
    Player registered = proxyServer.getPlayer(player.getUniqueId()).orElse(null);
    return pending.owner == player && !pending.cancelled
        && (registered == null || registered == player)
        && pendingConnects.get(player.getUniqueId()) == pending;
  }

  private boolean isCurrentStartupGeneration(String serverName, UUID generation) {
    synchronized (startingServers) {
      return generation != null && startingServers.contains(serverName)
          && generation.equals(plugin.getStartingServerGenerations().get(serverName));
    }
  }

  private void scheduleInitialIdleCheck(String serverName, String serverId) {
    long idleCheckDelay = configurationManager.getIdleStartShutdownTime();
    if (idleCheckDelay < 0) return;
    PteroServerInfo idleInfo = serverInfoMap.get(serverName);
    // timeout -1 (never idle-stop) and balancer-owned lobbies/limbos are out of scope
    if ((idleInfo != null && idleInfo.getTimeout() < 0)
        || configurationManager.getBalancerLobbies().contains(serverName)
        || configurationManager.getBalancerLimbos().contains(serverName)) {
      return;
    }
    final UUID observedGeneration;
    synchronized (startingServers) {
      observedGeneration = plugin.getStartingServerGenerations().get(serverName);
      if (observedGeneration == null) return;
      joinedSinceColdStart.remove(serverName);
    }

    long recheckInterval = Math.max(5, configurationManager.getStartupInitialCheckDelay());
    // Stop polling a server that never comes up (crash loop / panel refused the start)
    long giveUpAtMs = System.currentTimeMillis()
        + (idleCheckDelay + configurationManager.resolveStartupTimeout(serverInfoMap.get(serverName))) * 1000L;

    proxyServer
        .getScheduler()
        .buildTask(
            plugin,
            new Runnable() {
              @Override
              public void run() {
                if (!isCurrentStartupGeneration(serverName, observedGeneration)
                    || configurationManager.getIdleStartShutdownTime() < 0) return;
                if (configurationManager.getAlwaysOnlineList() != null
                    && configurationManager.getAlwaysOnlineList().contains(serverName)) {
                  logger.debug("Initial idle check for {}: always-online, skipping.", serverName);
                  return;
                }

                if (joinedSinceColdStart.contains(serverName)) {
                  logger.debug("Initial idle check for {}: a player joined since the start. Normal idle timeout applies.", serverName);
                  return;
                }

                // Waiters/watchers/settle mean a transfer is still coming — not idle yet.
                // (startingServers is NOT a reason to wait: it stays set until someone joins,
                // which is exactly the "started but nobody came" case this check exists for.)
                if (hasActiveWaiters(serverName)) {
                  logger.debug(
                      "Initial idle check for {}: Waiters/watcher active. Rescheduling.",
                      serverName);
                  reschedule();
                  return;
                }

                if (!rateLimitTracker.canMakeRequest()) {
                  logger.debug("Initial idle check for {}: Rate limited. Rescheduling.", serverName);
                  reschedule();
                  return;
                }

                boolean online = apiClient.isServerOnline(serverName, serverId);
                if (!online && System.currentTimeMillis() >= giveUpAtMs) {
                  logger.debug("Initial idle check for {}: Server never came online. Giving up.", serverName);
                  return;
                }
                if (online) {
                  if (apiClient.isServerEmpty(serverName) && !hasActiveWaiters(serverName)) {
                    // Recheck after the panel queries; never stop a known replacement start.
                    if (!isCurrentStartupGeneration(serverName, observedGeneration)
                        || configurationManager.getIdleStartShutdownTime() < 0
                        || joinedSinceColdStart.contains(serverName)
                        || hasActiveWaiters(serverName)) return;
                    logger.info(
                        messagesManager.raw(MessageKey.SERVER_IDLE_SHUTDOWN)
                            .replace("<server>", serverName));
                    apiClient.powerServer(serverId, PowerSignal.STOP);
                    releaseObservedStartingState(serverName, observedGeneration);
                  } else if (!apiClient.isServerEmpty(serverName)) {
                    logger.debug("Initial idle check for {}: Players present. Cancelling idle shutdown task.", serverName);
                    releaseObservedStartingState(serverName, observedGeneration);
                  } else {
                    reschedule();
                  }
                } else {
                  logger.debug("Initial idle check for {}: Server not online yet. Rescheduling.", serverName);
                  reschedule();
                }
              }

              private void reschedule() {
                proxyServer
                    .getScheduler()
                    .buildTask(plugin, this)
                    .delay(recheckInterval, TimeUnit.SECONDS)
                    .schedule();
              }
            })
        .delay(idleCheckDelay, TimeUnit.SECONDS)
        .schedule();
  }
}