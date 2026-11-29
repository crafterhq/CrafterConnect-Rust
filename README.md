# Crafter Connector for Rust (uMod / Oxide, Carbon)

Delivers Crafter store purchases to a Rust server. Protocol: backend `docs/architecture/game-connectors.md`.
One file, `CrafterConnector.cs`, compiled by Oxide (or Carbon) when the server loads it.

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
6. `crafter.status` shows whether the server is linked.

## Config

| Key | Default | Meaning |
| --- | --- | --- |
| `apiUrl` | `https://api.crafter.net.tr` | Crafter API base URL |
| `serverToken` | empty | Written by `crafter.connect`; can be pasted manually (reload the plugin afterwards) |
| `serverId` | empty | Written by `crafter.connect` |
| `pollIntervalSeconds` | `10` | Seconds between polls (min 5) |
| `onlineOnly` | `true` | Deliver only to players who are on the server |
| `commandDelayMs` | `250` | Pause between commands |
| `debug` | `false` | Verbose logs |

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
2. **Plugin.** Copy `CrafterConnector.cs` to `oxide/plugins/`. Expect `Loaded plugin Crafter Connector v1.0.0 by Crafter`
   and `[Crafter] Not linked yet. Create a link code in the Crafter panel and run: crafter.connect <CODE>`.
3. **Config.** In `oxide/config/CrafterConnector.json` set `"apiUrl": "https://dev-api.crafter.net.tr"` and
   `"debug": true`, then `oxide.reload CrafterConnector`.
4. **Link.** dev-app.crafter.net.tr → the store → *Servers → Connect server* → Rust → copy the code. On the server
   console (or RCON): `crafter.connect <CODE>`. Expect `[Crafter] Linked to store "<store>" (token cct_xxxx...)` and
   `[Crafter] Delivery started (token cct_xxxx..., poll every 10s, online-only True)`. The panel shows the server
   online within ~30 s. The token is in the config file only, never in the console log.
5. **Product.** Create a test product on that server with the command `inventory.giveto {steamid64} wood 100`.
6. **Purchase.** Join the server, buy the product on the dev storefront (test payment). Within ~10 s:
   `[Crafter] 1 command(s) received.`, 100 wood in your inventory, `[Crafter] Delivered cmd_...`. The order shows as
   delivered.
7. **Online-only.** Leave, buy again: nothing runs. Join: it runs within one poll.
8. **Exactly once.** `oxide.reload CrafterConnector` right after a delivery: the command does not run again
   (`oxide/data/CrafterConnector/executed.json` holds its id).
9. **Revoke.** Delete the server in the panel: one `[Crafter] The server token was revoked ...` line, polling stops.

## CI

`rust/ci/compile-check.sh` compiles this file in CI against the current public Rust build's managed assemblies (only
`RustDedicated_Data/Managed/*.dll`, fetched anonymously from Steam with DepotDownloader and cached on the agent) plus
the pinned Oxide.Rust release, once with `OXIDE` and once with `CARBON` defined. Bump `oxideVersion` in
`azure-pipelines.yml` after a Rust force-wipe update.
