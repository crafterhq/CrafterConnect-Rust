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
