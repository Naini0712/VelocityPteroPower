# Virtual Limbo runtime smoke-test checklist

Status: **NOT EXECUTED**. Unit/contract CI and optional LimboAPI build are not a substitute for a real Velocity client session. Keep PR #1 draft until the matrix below is recorded.

## Safety and prerequisites

- Use a **separate test Velocity proxy** with a test copy of the VPP plugin and compatible LimboAPI. Do not deploy the PR build to the production proxy or change any production backend mods, forwarding secrets, authentication, or server settings.
- Preserve online authentication, modern forwarding, whitelist, maintenance and permission policy. Do **not** disable authentication or forwarding to make a test pass.
- Confirm the test proxy can reach an already-running compatible backend **without virtual limbo** first. Record any baseline failure separately.
- Start with virtual limbo **disabled**, then test backend switching with virtual limbo enabled, and only then explicitly enable the **separate default-disabled initial-login** option.
- Keep an emergency way to disable the feature and restart the test proxy. Use disposable test accounts and a non-production Pterodactyl target if available.
- Note the exact VPP commit, Velocity build, LimboAPI build, Java version, client version, backend type, proxy forwarding mode, and configuration (redact credentials).

## Build the candidate

The GitHub Actions **Fork verification** workflow builds the optional adapter using the pinned LimboAPI source and uploads a `vpp-virtual-limbo-build` artifact. The ordinary default-profile JAR is **not** evidence that the optional adapter is present. Use the artifact from the exact PR head and confirm its JAR contains `de/tubyoub/velocitypteropower/service/LimboApiGateway.class` and does **not** embed `net/elytrium/limboapi/` classes.

## Execution matrix

Record PASS/FAIL/BLOCKED, timestamps, player/session ID (non-secret), VPP logs, proxy logs and Pterodactyl power events for every case.

| ID | Setup/action | Expected result |
| --- | --- | --- |
| B01 | Virtual limbo disabled; connect to online compatible backend | Existing login and backend routing unchanged |
| B02 | Virtual limbo disabled; offline backend | Existing physical waiting/fallback behavior unchanged |
| S01 | Authenticated player switches from online backend to offline target | One startup request; enters virtual waiting after admission |
| S02 | Target becomes ready after S01 | Exactly one transfer attempt; matching backend post-connect confirms success |
| S03 | Two admitted players select same offline target | One cold-start power request; independent waiting and transfer sessions |
| S04 | Disconnect while ENTERING or WAITING | Queue and virtual reservation released; no orphan session |
| S05 | Startup times out while WAITING | Bounded cleanup and user-facing failure; no infinite retry |
| S06 | Provider spawn fails / never reports ready | Failure or entry timeout; no permanent reservation |
| S07 | Transfer callback fails / target rejects / transfer times out | No false successful join; bounded retry/cleanup; no loop |
| S08 | Old provider callback after disconnect and reconnect | Old callback cannot remove or disconnect the replacement session |
| S09 | Proxy shuts down with active virtual waiters | Sessions closed and provider disposed safely |
| A01 | Initial-login option disabled | No virtual entry before a backend is joined |
| A02 | Initial-login option enabled; authenticated allowed player, offline target | Post-login admission precedes virtual entry; target eventually receives player |
| A03 | Authentication denied / whitelist / maintenance / permission denied | Virtual waiting does not bypass denial |
| A04 | Rate limit / capacity / password restriction | Existing rejection/queue policy preserved |
| A05 | Another plugin denies or reroutes pre-connect | VPP does not override its denial or destination |
| A06 | Initial login while target is already starting | No duplicate power request; no unbounded waiting |
| V01 | Minecraft 1.20.1 compatible client and backend | PLAY-state virtual entry/transfer where supported |
| V02 | Minecraft 1.21.1 compatible client and backend | CONFIGURATION-state initial entry and successful transfer |
| V03 | Minecraft 26.3 compatible client and backend | CONFIGURATION-state initial entry and successful transfer where supported |
| V04 | Incompatible client/backend or modpack handshake | Clear bounded failure; no protocol downgrade or retry storm |

For V01–V03, mark **BLOCKED** rather than PASS if that protocol or backend pairing is not supported by the exact Velocity/LimboAPI versions. Do not interpret a successful virtual-world spawn as proof that the backend supports the client.

## Evidence and go/no-go

For each scenario, capture: client screenshot or disconnect text, proxy/VPP logs around PostLoginEvent, ServerPreConnectEvent, Limbo spawn, target power request, backend post-connect and cleanup; Pterodactyl start event count; and observed session/queue cleanup. Redact IPs, tokens and account identifiers before sharing.

**GO** only after baseline B01–B02, applicable S/A/V cases, and all security-denial cases pass on the actual test proxy; document unsupported combinations explicitly. **NO-GO** for authentication bypass, duplicate start, stale-session disconnect, infinite retry, leaking reservations, or unverified modern forwarding. Do not merge, deploy or enable initial-login virtual waiting on production based on CI alone.
