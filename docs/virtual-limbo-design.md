# Virtual limbo integration

## Status
Design requirements; implementation and runtime compatibility not yet verified.

## Mandatory constraints
- No changes to existing backend servers: no additional mods/plugins, version changes, or configuration edits.
- Preserve authentication, forwarding security, permissions, maintenance, whitelist, rate limits and existing VPP lifecycle behavior. Do not silently weaken security to enable connectivity.
- Support mixed backend Minecraft versions and client-specific virtual waiting protocols. Initial validation targets 1.20.1, 1.21.1 and 26.3 where supported by Velocity/LimboAPI. This is not arbitrary cross-version modded backend translation; transfer requires compatible client, backend and existing forwarding configuration.
- Virtual waiting must not require a physical waiting server. Keep existing physical waiting behavior as an optional compatibility path when virtual waiting is disabled.
- Start target on demand, queue while starting, automatically transfer when ready, and report incompatibility or failures without endless retries.

## Proposed architecture
Optional LimboAPI integration in VPP core; preserve all existing admission checks before entering virtual waiting. Track virtual sessions explicitly rather than assuming Player.getCurrentServer() is present. Use LimboAPI session transfer and observe backend connection events with bounded timeout; handle cancellation, disconnect and shutdown. Verify initial-login authentication ordering before implementing entry. Do not assume public addon routing hooks preserve the core admission checks.

## Acceptance tests
- Existing baseline tests remain passing with virtual mode disabled.
- Authenticated initial login and transfer from an existing backend; no admission bypass.
- Offline target starts once, multiple players queue, successful transfers clear queue.
- Disconnect, startup timeout, API timeout, incompatible client/backend and failed transfer are handled safely.
- Mixed-version virtual waiting sessions with representative compatible backend transfers; Forge, NeoForge and Vanilla as supported by existing connection setup.
- No changes to production backend settings or mods during tests.

## Baselines and open issues
VPP baseline e852f21 (0.9.6-beta); prior local baseline verify passed 92 tests. LimboAPI 1.2.0 with typed Gson map compatibility fix previously initialized on the test Velocity 4.3.2-SNAPSHOT. Actual login/transfer remains unverified. Existing modern forwarding compatibility is a separate prerequisite; if a backend cannot already accept the secure proxy connection, report that limitation rather than modify it. Panel API timeouts also need independent handling.

## Detailed integration plan
The branch already contains VirtualLimboGateway, VirtualLimboSessions, VirtualLimboCoordinator and optional PlayerConnectionHandler hooks. Reuse these rather than introducing a second queue. The optional provider is wired in VelocityPteroPower; runtime verification remains pending.

| State | Entry condition | Exit condition |
| --- | --- | --- |
| ENTERING | Admission checks passed, unique ticket reserved | Provider ready, failure, disconnect or bounded entry timeout |
| WAITING | Provider confirms spawn | Target ready, cancellation or startup timeout |
| TRANSFERRING | Target matches ticket and provider accepts transfer | Matching ServerPostConnectEvent, failure, disconnect or bounded transfer timeout |

Use ticket generation to reject stale callbacks. Keep the existing startup watcher as the owner of server power and queue scheduling. Do not count a transfer request as a successful join. Clear pending retries, persistent queue entries and virtual session handles on terminal outcomes. A provider must not close a newer session in response to a stale callback. Validate timeout and shutdown cleanup before enabling the provider.

### Initial connection
The existing tryVirtualHolding hook requires a previous backend and PLAY state. Retain that path and introduce a separate, default-disabled initial-login eligibility path.

Source investigation (LimboAPI pinned a72ac52 and Velocity dev/3.0.0, not yet verified against the deployed binary):
- LoginTasksQueue runs PermissionsSetupEvent, LoginEvent and connection registration before PostLoginEvent and initial server selection. LoginLimboRegisterEvent precedes these checks and must not be used for admission.
- AuthSessionHandler disconnects if PlayerChooseInitialServerEvent has no destination. ConnectedPlayer treats a denied ServerPreConnectEvent as CONNECTION_CANCELLED without an additional disconnect. Use the latter as the candidate entry point.
- LimboImpl supports CONFIG-to-PLAY entry and LimboPlayerImpl supports transfer back through CONFIG for modern clients. Wait for onSpawn before transfer. LimboPlayer.disconnect() can reconnect to a previous backend; cancellation must not use it.

Implementation requirements:
1. Track successful post-login admission for the exact Player instance, clear on disconnect, and require no previous/current backend for initial entry. Allow PLAY for legacy clients and CONFIG for supported modern clients only; reject other states.
2. Keep entry inside the existing managed offline-server path after routing, maintenance, whitelist, password, rate and capacity decisions. Respect pre-existing event denial and routing overrides; do not introduce a new admission bypass. Audit listener ordering and VPP-initiated transfer markers before enabling.
3. Keep existing startup ownership and queue. Handle already-starting targets without duplicate power requests; do not change capacity queue policy implicitly. Virtual-only configuration must not depend on a physical holding server being configured.
4. Bound ENTERING and TRANSFERRING, clear matching pending and persistent queue entries on terminal failure, and disconnect failed initial waiters explicitly. Protect cleanup by ticket and Player identity; a stale callback must not disconnect a newer session. Audit provider shutdown/entry races.
5. Keep initial entry independently disabled by default until runtime validation. Test denied login, permissions, routing, whitelist, maintenance, password, rate/capacity limits, online targets, concurrent cold starts, disconnect and timeout, and successful transfer for each supported protocol. Verify unchanged backend forwarding separately.

MCAM remains the sole idle shutdown owner (30 minutes); no changes to backend settings or MCAM are required by this design.

### Provider and rollout
Use an optional LimboAPI adapter behind VirtualLimboGateway, disabled by default. Validate dependency presence and supported protocol at initialization; fail safely without changing existing backend configuration. Test the adapter and timeout paths with fake gateways before runtime tests. Preserve existing physical waiting behavior when disabled. Do not deploy or merge until CI and representative runtime tests pass.

### Backend compatibility gate
Virtual waiting does not solve online-mode backend rejection by Velocity modern forwarding. For unchanged online-mode backends, separately evaluate authenticated client-side transfer to the original backend endpoint where the client supports it, including reachability, version compatibility, modded handshake and security. This is an alternative architecture to investigate, not an implemented or verified capability. Never switch backend authentication off to satisfy this requirement.
