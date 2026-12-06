# Configuration Holding — runtime verification

Experimental initial-login holding mode. It is independent of LimboAPI, does not enter PLAY, and resumes the original allowed Velocity connection event when the shared startup watcher reports the backend ready. Server switches still use existing behavior.

## Configuration

```yaml
initialHolding:
  defaultMode: INHERIT
  serverOverrides:
    testbackend: CONFIGURATION
```

`INHERIT` preserves the old virtual-limbo initial-login flag; `LEGACY` opts out of experimental initial holding; `VIRTUAL_LIMBO` requires the optional LimboAPI integration. `CONFIGURATION` needs a CONFIGURATION-capable protocol (1.20.2+) and compatible Velocity implementation methods. Existing config files may need this section added manually; restart after changing modes. No automatic Mod detection or cross-Modpack server switching is implied.

## Prototype evidence (2026-12-06, isolated environment)

Velocity 4.3.1, Java 25, NeoForge 21.1.248 / Minecraft 1.21.1, required mod Upgraded Iron Chests 1.5, forwarding via PCF. Mock panel with already-running backend; prototype was separate from VPP.

| ID | Result |
| --- | --- |
| C03-1 / C03-2 | PASS: 15 s delay and actual backend login (two attempts) |
| C03-3 | FAIL before KeepAlive: two connections closed after approximately 30 s |
| C03-3B | PASS after KeepAlive: 60.006 s, 12 sends, backend join |
| C03-4 | PASS: 300.002 s, 60 sends, backend join |
| C03-5 | PASS: 600.005 s, 120 sends, backend join, zero sends after resume |
| C03-6 | PASS: two disconnects at 20.596 s and 21.381 s, same-second cancellation and zero registered sessions; no further send observed |

No production traffic or real panel starts in these trials. Individual replies, multi-user live load, and observation past both original cancelled timers' deadlines were not separately verified.

## C05 — integrated runtime checklist (not yet executed)

Use only the isolated proxy and mock panel. Remove the independent configuration-holding-test helper before deployment. Use the PR CI artifact including the optional LimboAPI adapter if checking Virtual Limbo regressions. Confirm artifact provenance. Do not use nightly builds as a substitute for the tested artifact.

- C05-1: online backend, no hold, no power request.
- C05-2: offline backend, one mock START, wait in CONFIGURATION, mock ready + real NeoForge backend handshake, backend join.
- C05-3: prolonged startup, one wait of at least 300 s; if verifying the full 600 s limit, ensure the target becomes online before the configured watcher deadline or increase it only in the isolated config.
- C05-4: disconnect while starting, immediate cancellation, reconnect, no duplicate START, eventual join; observe old timer deadline where possible.
- C05-5: startup timeout with explicit disconnect, zero remaining holds, no stale dispatch after a late online state. Use a short configured timeout for this scenario; unit tests separately cover CANCEL and KEEP_STARTING.
- C05-6: maintenance / whitelist / password / rate-limit / capacity protections, prior denial or reroute; access changes during holding.
- C05-7: capacity queue only starts once a slot frees; multiple waiters if two accounts available.
- C05-8: reload / proxy shutdown, no continuation leak; existing legacy/virtual waiting regression and normal server switch.
- M03–M05: mismatch handling, different Modpacks, explicit target selection. Do not treat one required-mod combination as proof of all Modpacks.

Expected VPP log markers: `Configuration holding started`, `Configuration holding READY` / `DISCONNECTED` / `CANCELLED` (elapsed, keepAlives, active), and `Confirmed configuration holding transfer` only after the requested backend is connected. A READY event alone is not proof of a join. KeepAlive count is an invocation count, not a count of separately measured responses.

All runtime results must be recorded from actual proxy/backend/client and mock panel evidence; CI only verifies build and automated tests.
