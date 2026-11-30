# Crafter Connector for Rust (uMod / Oxide, Carbon)

Delivers Crafter store purchases to a Rust server. Protocol: backend `docs/architecture/game-connectors.md`.
One file, `CrafterConnector.cs`, compiled by Oxide (or Carbon) when the server loads it, plus the optional
`Oxide.Ext.CrafterConnect.dll` for the WebSocket transport on Oxide (see below).

## Install

1. Install [uMod / Oxide](https://umod.org/games/rust) or [Carbon](https://carbonmod.gg/) on the server.
2. Copy `CrafterConnector.cs` to `oxide/plugins/` (Carbon: `carbon/plugins/`). It loads automatically.
3. The config `oxide/config/CrafterConnector.json` (Carbon: `carbon/configs/`) is created.
4. In the Crafter panel open *Servers → Connect server*, choose Rust and copy the link code.
5. On the **server console** (or RCON) run:

   ```
   crafter.connect K7QM-4XPD
   ```

   The token is written to the config file. Keep that file private.
6. `crafter.status` shows whether the server is linked and which transport it uses.
7. Oxide only, recommended: install the WebSocket extension (next section).

## WebSocket extension (Oxide)

Oxide compiles plugins in a sandbox without `System.Net`, so on Oxide the WebSocket comes from a small extension,
`Oxide.Ext.CrafterConnect.dll` (source: `extension/Oxide.Ext.CrafterConnect.cs`, built by CI). It is optional:
without it the plugin delivers over HTTP long-poll (purchases still arrive within about a second, with more requests
and without the backend's live status requests).

1. Take `Oxide.Ext.CrafterConnect.dll` from the CI artifact (`connectors/rust/`).
2. Copy it to `RustDedicated_Data/Managed/` (next to `Oxide.Core.dll`).
3. Restart the server (extensions load at start-up, not on `oxide.reload`). The console shows
   `Loaded extension CrafterConnect v1.0.0 by Crafter`.
4. `crafter.status` shows `transport: websocket (session ws_…)`.

The extension is only a socket pipe for the plugin (core plugin `CrafterConnectSocket`); it does not change the
sandbox for other plugins and never logs the token.

**Carbon** has no sandbox: the plugin opens the WebSocket itself, no extension needed.

## Config

| Key | Default | Meaning |
| --- | --- | --- |
| `apiUrl` | `https://api.crafter.net.tr` | Crafter API base URL |
| `serverToken` | empty | Written by `crafter.connect`; can be pasted manually (reload the plugin afterwards) |
| `serverId` | empty | Written by `crafter.connect` |
| `transport` | `auto` | `auto`: WebSocket with automatic HTTP long-poll fallback; `http`: HTTP long-poll only |
| `pollIntervalSeconds` | `10` | HTTP mode: pause after a failed or busy cycle (min 5); long polls run back to back |
| `allowConsole` | `false` | Let the Crafter panel run console commands on this server (`console.exec`, output returned). Off by default |
| `onlineOnly` | `true` | Deliver only to players who are on the server |
| `commandDelayMs` | `250` | Pause between commands |
| `debug` | `false` | Verbose logs |

## Transport

With the extension (Oxide) or on Carbon the connector talks to Crafter over **WebSocket protocol 3** (backend `docs/architecture/game-connectors.md` section 9)
and falls back to **HTTP long-poll** by itself:

- Start: WebSocket to `wss://<api>/website/plugin/wss?protocol=3` with the token in the `Authorization` header (never
  in the URL). Purchases are pushed the moment they are paid; acks, player joins/quits and a ping every 25 s go over
  the same socket. The backend can ask the server for its player list, a player's online state and the server status.
- Reconnect: backoff 1 s, 2 s, 4 s … 60 s with jitter, reset after a minute of uptime. Close codes from the backend
  are honoured (4003 store unavailable → 5 min, 4009 another process uses the same token → warning, ≥ 60 s, …).
- Fallback: after 3 failed handshakes in a row (proxy or firewall without WebSocket support) or close 4004 it switches
  to `GET /plugin/v2/commands?wait=25` long-poll and tries the WebSocket again every 5 min (30 min after 4004). When the
  WebSocket is back the current long poll finishes and HTTP stops. Nothing is lost or run twice in the switch: the
  executed-command journal and the in-flight set skip duplicates, unconfirmed acks are resent.
- Revocation (close 4001 or HTTP 401) stops both transports with one log line; run the connect command again.
- `"transport": "http"` (config) skips the WebSocket entirely.

The status command shows the transport in use, e.g. `transport: websocket (session ws_…)` or
`transport: http long-poll (WebSocket retry in 4 min)`.

## Product commands

Commands run on the server console. Variables filled by the connector:

| Variable | Value |
| --- | --- |
| `{steamid64}` / `{player_id}` | Buyer's SteamID64 (from Steam sign-in on the store) |
| `{player_name}` | Live in-game name (waits until the player is online) |
| `{username}` | Live name if online, otherwise the identity |

Examples: `oxide.usergroup add {steamid64} vip`, `inventory.giveto {steamid64} rifle.ak 1`. The backend placeholders
`%steam_id%` and `%username%` also work.

Executed command ids are kept in `oxide/data/CrafterConnector/executed.json` so a redelivered command never runs twice.

## Logs

Logs start with `[Crafter]` and show only the first 8 characters of the token.

## Manual smoke test (dev)

Run before a release, on a throwaway server. Needs a dev store with the Rust flag on and a Steam account linked to the
buyer account.

1. **Server.** SteamCMD, anonymous: `app_update 258550 validate` (Rust dedicated server, ~15 GB disk, 8 GB RAM for a
   small map, e.g. `+server.worldsize 1000 +server.seed 1 +server.maxplayers 10`). Unzip the Oxide.Rust (or Carbon)
   release over the server folder. `oxide.version` (Carbon: `c.version`) answers on the console.
2. **Plugin.** Copy `CrafterConnector.cs` to `oxide/plugins/`. Expect `Loaded plugin Crafter Connector v1.1.0 by Crafter`
   and `[Crafter] Not linked yet. Create a link code in the Crafter panel and run: crafter.connect <CODE>`.
3. **Config.** In `oxide/config/CrafterConnector.json` set `"apiUrl": "https://dev-api.crafter.net.tr"` and
   `"debug": true`, then `oxide.reload CrafterConnector`.
4. **Link.** dev-app.crafter.net.tr → the store → *Servers → Connect server* → Rust → copy the code. On the server
   console (or RCON): `crafter.connect <CODE>`. Expect `[Crafter] Linked to store "<store>" (token cct_xxxx...)` and
   `[Crafter] Delivery started (token cct_xxxx..., transport websocket with http fallback, online-only True)` and
   `[Crafter] Connected over WebSocket (session ws_...)` (Oxide without the extension: `transport http long-poll`). The panel shows the server
   online within ~30 s. The token is in the config file only, never in the console log.
5. **Product.** Create a test product on that server with the command `inventory.giveto {steamid64} wood 100`.
6. **Purchase.** Join the server, buy the product on the dev storefront (test payment). Within a second:
   100 wood in your inventory, `[Crafter] Delivered cmd_...`. The order shows as
   delivered.
7. **Online-only.** Leave, buy again: nothing runs. Join: it runs right away.
8. **Exactly once.** `oxide.reload CrafterConnector` right after a delivery: the command does not run again
   (`oxide/data/CrafterConnector/executed.json` holds its id).
9. **Revoke.** Delete the server in the panel: one `[Crafter] The server token was revoked ...` line, nothing reconnects.
10. **Without the extension.** Remove `Oxide.Ext.CrafterConnect.dll`, restart: one warning that it is not installed,
    purchases still arrive over HTTP long-poll.

## CI

`rust/ci/compile-check.sh` compiles this file in CI against the current public Rust build's managed assemblies (only
`RustDedicated_Data/Managed/*.dll`, fetched anonymously from Steam with DepotDownloader and cached on the agent) plus
the pinned Oxide.Rust release, once with `OXIDE` and once with `CARBON` defined, and builds
`Oxide.Ext.CrafterConnect.dll` against the same references. Bump `oxideVersion` in
`azure-pipelines.yml` after a Rust force-wipe update.
