# Virtual limbo implementation plan

Reviewed against the pinned VPP development branch and LimboAPI 1.2.0 investigation. This is a design, not a claim of runtime compatibility.

## Integration points
- `handler/PlayerConnectionHandler.java`: `onServerPreConnect` (182) routes addon events before internal checks; do not implement virtual waiting as an addon reroute. Preserve admission checks and offline decision at 343.
- `handleOfflineServerConnection` (379): existing-start path (385), power request (480–501), holding selection (503–589). Integrate optional virtual holding after applicable admission and capacity checks, without duplicate start signals. Preserve physical holding fallback and explicit disconnect policy.
- `pruneInactiveWaiters` (931): current backend absence is currently cancellation. Accept only an explicitly tracked, active virtual session for the same target, not arbitrary players without a backend.
- `connectPlayerToServer` (1041 onward): current backend and PLAY required. Introduce virtual transfer branch before physical readiness check. LimboPlayer.disconnect(target) is fire-and-forget; confirm via backend connection event and bounded timeout, not immediate success. Preserve backend denial and avoid retry storms.
- `VelocityPteroPower.java`: service construction and event registration; optional dependency and lifecycle cleanup. Keep default disabled and avoid loading LimboAPI-linked classes when absent.
- `lobby/LobbyBalancerManager.java`: avoid physical waiting power requests in virtual-only mode; preserve real lobby management.

## Session model
Track UUID, target, unique generation and states ENTERING, WAITING, TRANSFERRING, TERMINATED. Stale callbacks must not affect newer sessions. Entry reservation precedes asynchronous spawn; spawn failure removes reservation and follows configured safe fallback. Transfer is single-flight; success only on matching backend connection event. Disconnect, cancellation, timeout and shutdown clean up both queue and virtual session. Do not treat limbo exit alone as successful transfer. Synchronize state changes and keep protocol operations on the appropriate event loop.

## Initial login gate
LimboAPI LoginLimboRegisterEvent precedes normal Velocity LoginEvent/permissions lifecycle. Do not use it to bypass authentication or admission. Validate a post-authentication entry mechanism on the actual Velocity build, including initial connection cancellation behavior, before enabling initial-login virtual waiting. If no safe mechanism exists, keep this feature disabled for initial login until resolved.

## Delivery order
1. Implement and unit-test independent session state model, without changing existing runtime behavior.
2. Add optional LimboAPI adapter and dependency packaging; compile against pinned API, never shade a second API copy.
3. Test authenticated entry/exit and initial login on test proxy; confirm backend forwarding prerequisites without modifying existing backends.
4. Wire VPP queue, power lifecycle, configuration, events and timeouts; verify disabled mode regression tests.
5. Test concurrent clients, mixed protocols, incompatible target, API timeout and cancellation. Only then consider deployment.

## Compatibility boundary
A mixed-version proxy is not a universal protocol translator. Virtual waiting uses each supported client protocol; backend transfers require compatible client/modpack and existing secure forwarding. No backend changes, no security downgrade. Version mismatch must not trigger repeated transfers.
