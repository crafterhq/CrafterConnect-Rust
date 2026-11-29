using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Text.RegularExpressions;
using Newtonsoft.Json;
using Oxide.Core;
using Oxide.Core.Libraries;

namespace Oxide.Plugins
{
    /// <summary>
    /// Crafter connector for Rust (uMod / Oxide, Carbon-compatible). Delivers Crafter store purchases following
    /// docs/architecture/game-connectors.md (backend repository): link code + server token, HTTP polling, {variables},
    /// online-only mode, ack / nack with a local journal so a command never runs twice.
    /// Oxide plugins cannot use System.Net / System.IO, so this file uses webrequest, timers and the data file system.
    /// </summary>
    [Info("Crafter Connector", "Crafter", "1.0.0")]
    [Description("Delivers Crafter store purchases to this Rust server")]
    public class CrafterConnector : RustPlugin
    {
        private const string Game = "rust";
        private const string ConnectorVersion = "1.0.0";
        private const string JournalFile = "CrafterConnector/executed";
        private const int JournalCapacity = 2000;
        private const float HeartbeatSeconds = 30f;
        private const float MaxBackoffSeconds = 300f;

        private static readonly Regex Token = new Regex(@"\{([a-z0-9_]+)\}", RegexOptions.Compiled);
        private static readonly Regex SteamId64 = new Regex(@"^7656119\d{10}$", RegexOptions.Compiled);
        private static readonly string[] OnlineVariables = { "player_name", "userid" };

        #region Config

        private class PluginConfig
        {
            [JsonProperty("apiUrl")]
            public string ApiUrl = "https://api.crafter.net.tr";

            [JsonProperty("serverToken")]
            public string ServerToken = "";

            [JsonProperty("serverId")]
            public string ServerId = "";

            [JsonProperty("pollIntervalSeconds")]
            public int PollIntervalSeconds = 10;

            [JsonProperty("onlineOnly")]
            public bool OnlineOnly = true;

            [JsonProperty("commandDelayMs")]
            public int CommandDelayMs = 250;

            [JsonProperty("debug")]
            public bool Debug = false;
        }

        private PluginConfig _config;

        protected override void LoadDefaultConfig() => _config = new PluginConfig();

        protected override void LoadConfig()
        {
            base.LoadConfig();
            try
            {
                _config = Config.ReadObject<PluginConfig>();
                if (_config == null) throw new Exception("empty config");
            }
            catch
            {
                PrintError("Config file is invalid; using defaults.");
                LoadDefaultConfig();
            }
            SaveConfig();
        }

        protected override void SaveConfig() => Config.WriteObject(_config, true);

        private string ApiUrl => string.IsNullOrWhiteSpace(_config.ApiUrl)
            ? "https://api.crafter.net.tr"
            : _config.ApiUrl.Trim().TrimEnd('/');

        private bool Linked => !string.IsNullOrWhiteSpace(_config.ServerToken);

        private static string TokenPrefix(string token) =>
            string.IsNullOrEmpty(token) ? "(none)" : token.Substring(0, Math.Min(8, token.Length)) + "...";

        #endregion

        #region Models

        private class CommandIdentity
        {
            [JsonProperty("type")] public string Type;
            [JsonProperty("value")] public string Value;
        }

        private class PendingCommand
        {
            [JsonProperty("commandId")] public string CommandId;
            [JsonProperty("command")] public string Command;
            [JsonProperty("player")] public string Player;
            [JsonProperty("identity")] public CommandIdentity Identity;
            [JsonProperty("requireOnline")] public bool? RequireOnline;
            [JsonProperty("connector")] public object Connector;
        }

        private class PollResponse
        {
            [JsonProperty("commands")] public List<PendingCommand> Commands;
        }

        private class ConnectResponse
        {
            [JsonProperty("serverId")] public string ServerId;
            [JsonProperty("serverToken")] public string ServerToken;
            [JsonProperty("store")] public Dictionary<string, object> Store;
        }

        private class ErrorResponse
        {
            [JsonProperty("type")] public string Type;
        }

        private class OnlinePlayer
        {
            public string SteamId64;
            public string Name;
        }

        #endregion

        #region State

        private readonly Queue<PendingCommand> _work = new Queue<PendingCommand>();
        private readonly List<Dictionary<string, string>> _acks = new List<Dictionary<string, string>>();
        private readonly List<Dictionary<string, string>> _nacks = new List<Dictionary<string, string>>();
        private List<string> _journal = new List<string>();
        private HashSet<string> _journalSet = new HashSet<string>();

        private Timer _pollTimer;
        private Timer _heartbeatTimer;
        private bool _requestInFlight;
        private bool _processing;
        private bool _helloSent;
        private bool _revoked;
        private float _backoffSeconds;
        private DateTime _nextAllowedUtc = DateTime.MinValue;

        #endregion

        #region Lifecycle

        private void OnServerInitialized()
        {
            LoadJournal();
            StartDelivery();
        }

        private void Unload()
        {
            _pollTimer?.Destroy();
            _heartbeatTimer?.Destroy();
        }

        private void StartDelivery()
        {
            _pollTimer?.Destroy();
            _heartbeatTimer?.Destroy();
            _revoked = false;
            _helloSent = false;
            if (!Linked)
            {
                PrintWarning("[Crafter] Not linked yet. Create a link code in the Crafter panel and run: crafter.connect <CODE>");
                return;
            }
            var seconds = Math.Max(5, _config.PollIntervalSeconds);
            _pollTimer = timer.Every(seconds, Poll);
            _heartbeatTimer = timer.Every(HeartbeatSeconds, Heartbeat);
            Heartbeat();
            Puts($"[Crafter] Delivery started (token {TokenPrefix(_config.ServerToken)}, poll every {seconds}s, online-only {_config.OnlineOnly}).");
        }

        #endregion

        #region Console commands

        [ConsoleCommand("crafter.connect")]
        private void CmdConnect(ConsoleSystem.Arg arg)
        {
            if (arg.Connection != null)
            {
                arg.ReplyWith("[Crafter] Run this command on the server console.");
                return;
            }
            var code = arg.GetString(0, "").Trim();
            if (code.Length == 0)
            {
                arg.ReplyWith("[Crafter] Usage: crafter.connect <CODE>");
                return;
            }
            var body = new Dictionary<string, object>
            {
                ["code"] = code,
                ["game"] = Game,
                ["platform"] = IsCarbon() ? "carbon" : "oxide",
                ["pluginVersion"] = ConnectorVersion,
                ["protocol"] = 2,
                ["transport"] = "http_poll",
                ["server"] = new Dictionary<string, object>
                {
                    ["name"] = ConVar.Server.hostname,
                    ["host"] = ConVar.Server.ip,
                    ["port"] = ConVar.Server.port,
                    ["gameVersion"] = Rust.Protocol.network.ToString(),
                    ["maxPlayers"] = ConVar.Server.maxplayers,
                },
            };
            Puts("[Crafter] Linking...");
            webrequest.Enqueue(ApiUrl + "/plugin/v2/connect", JsonConvert.SerializeObject(body), (status, response) =>
            {
                if (status != 200)
                {
                    var type = "http_" + status;
                    try
                    {
                        type = JsonConvert.DeserializeObject<ErrorResponse>(response)?.Type ?? type;
                    }
                    catch
                    {
                        // keep http_<status>
                    }
                    PrintError($"[Crafter] Link failed: {type}. Create a new code in the Crafter panel and try again.");
                    return;
                }
                ConnectResponse parsed = null;
                try
                {
                    parsed = JsonConvert.DeserializeObject<ConnectResponse>(response);
                }
                catch
                {
                    // handled below
                }
                if (parsed?.ServerToken == null)
                {
                    PrintError("[Crafter] Link failed: invalid_response.");
                    return;
                }
                _config.ServerToken = parsed.ServerToken;
                _config.ServerId = parsed.ServerId ?? "";
                SaveConfig();
                object storeName = null;
                parsed.Store?.TryGetValue("name", out storeName);
                Puts($"[Crafter] Linked to store \"{storeName ?? "?"}\" (token {TokenPrefix(parsed.ServerToken)}).");
                StartDelivery();
            }, this, RequestMethod.POST, JsonHeaders(false), 30f);
        }

        [ConsoleCommand("crafter.status")]
        private void CmdStatus(ConsoleSystem.Arg arg)
        {
            if (arg.Connection != null) return;
            arg.ReplyWith($"[Crafter] v{ConnectorVersion} ({(IsCarbon() ? "carbon" : "oxide")}), linked: {Linked} " +
                          $"(token {TokenPrefix(_config.ServerToken)}), revoked: {_revoked}, queued: {_work.Count}");
        }

        /// <summary>Carbon compiles plugins with the CARBON symbol; Oxide does not (no reflection needed).</summary>
        private static bool IsCarbon()
        {
#if CARBON
            return true;
#else
            return false;
#endif
        }

        #endregion

        #region HTTP

        private Dictionary<string, string> JsonHeaders(bool authorized)
        {
            var headers = new Dictionary<string, string> { ["Content-Type"] = "application/json" };
            if (authorized) headers["Authorization"] = "Bearer " + _config.ServerToken;
            return headers;
        }

        /// <summary>Common status handling; returns true when the call succeeded.</summary>
        private bool HandleStatus(int status, string what)
        {
            if (status == 200) return true;
            if (status == 401)
            {
                _revoked = true;
                _pollTimer?.Destroy();
                _heartbeatTimer?.Destroy();
                PrintError("[Crafter] The server token was revoked (server removed or reconnected). Run crafter.connect with a new link code.");
                return false;
            }
            _backoffSeconds = _backoffSeconds <= 0 ? 5f : Math.Min(_backoffSeconds * 2, MaxBackoffSeconds);
            _nextAllowedUtc = DateTime.UtcNow.AddSeconds(_backoffSeconds);
            PrintWarning($"[Crafter] {what} failed (HTTP {status}); retrying in {(int)_backoffSeconds}s.");
            return false;
        }

        private void Heartbeat()
        {
            if (!Linked || _revoked) return;
            var events = new List<object>();
            if (!_helloSent)
            {
                events.Add(new Dictionary<string, object>
                {
                    ["event"] = "hello",
                    ["data"] = new Dictionary<string, object>
                    {
                        ["platform"] = IsCarbon() ? "carbon" : "oxide",
                        ["version"] = ConnectorVersion,
                        ["protocol"] = 2,
                        ["gameVersion"] = Rust.Protocol.network.ToString(),
                        ["capabilities"] = new string[0],
                    },
                });
            }
            events.Add(new Dictionary<string, object>
            {
                ["event"] = "heartbeat",
                ["data"] = new Dictionary<string, object>
                {
                    ["online"] = BasePlayer.activePlayerList.Count,
                    ["maxPlayers"] = ConVar.Server.maxplayers,
                },
            });
            webrequest.Enqueue(ApiUrl + "/plugin/v2/events", JsonConvert.SerializeObject(new { events }), (status, _) =>
            {
                if (HandleStatus(status, "Heartbeat")) _helloSent = true;
            }, this, RequestMethod.POST, JsonHeaders(true), 30f);
        }

        private void Poll()
        {
            if (!Linked || _revoked || _requestInFlight || _processing) return;
            if (DateTime.UtcNow < _nextAllowedUtc) return;
            if (_acks.Count > 0 || _nacks.Count > 0)
            {
                FlushAcks(Poll);
                return;
            }
            var url = ApiUrl + "/plugin/v2/commands?limit=50&wait=0";
            if (_config.OnlineOnly)
                url += "&players=" + Uri.EscapeDataString(string.Join(",", OnlinePlayers().Select(p => p.SteamId64).Take(200)));
            _requestInFlight = true;
            webrequest.Enqueue(url, null, (status, response) =>
            {
                _requestInFlight = false;
                if (!HandleStatus(status, "Poll")) return;
                _backoffSeconds = 0;
                List<PendingCommand> commands;
                try
                {
                    commands = JsonConvert.DeserializeObject<PollResponse>(response)?.Commands ?? new List<PendingCommand>();
                }
                catch (Exception error)
                {
                    PrintWarning($"[Crafter] Could not read the poll response ({error.GetType().Name}).");
                    return;
                }
                if (commands.Count == 0) return;
                if (_config.Debug) Puts($"[Crafter] {commands.Count} command(s) received.");
                foreach (var command in commands) _work.Enqueue(command);
                ProcessNext();
            }, this, RequestMethod.GET, JsonHeaders(true), 30f);
        }

        private void FlushAcks(Action then = null)
        {
            if (_acks.Count == 0 && _nacks.Count == 0 || _requestInFlight)
            {
                then?.Invoke();
                return;
            }
            var acks = _acks.Take(200).ToList();
            var nacks = _nacks.Take(200).ToList();
            _requestInFlight = true;
            webrequest.Enqueue(ApiUrl + "/plugin/v2/acks", JsonConvert.SerializeObject(new { acks, nacks }), (status, _) =>
            {
                _requestInFlight = false;
                if (!HandleStatus(status, "Ack")) return;
                _acks.RemoveRange(0, acks.Count);
                _nacks.RemoveRange(0, nacks.Count);
                then?.Invoke();
            }, this, RequestMethod.POST, JsonHeaders(true), 30f);
        }

        #endregion

        #region Delivery

        private static List<OnlinePlayer> OnlinePlayers() =>
            BasePlayer.activePlayerList
                .Where(p => p != null && p.IsConnected)
                .Select(p => new OnlinePlayer { SteamId64 = p.UserIDString, Name = p.displayName ?? "" })
                .ToList();

        private void ProcessNext()
        {
            if (_work.Count == 0)
            {
                _processing = false;
                FlushAcks();
                return;
            }
            _processing = true;
            var command = _work.Dequeue();
            var ran = false;
            try
            {
                ran = Handle(command);
            }
            catch (Exception error)
            {
                PrintError($"[Crafter] {command?.CommandId} crashed: {error.GetType().Name}.");
            }
            var delay = ran ? Math.Max(0, _config.CommandDelayMs) / 1000f : 0f;
            if (delay > 0) timer.Once(delay, ProcessNext);
            else NextTick(ProcessNext);
        }

        /// <summary>Handles one command; returns true when a console command ran.</summary>
        private bool Handle(PendingCommand command)
        {
            if (string.IsNullOrEmpty(command?.CommandId)) return false;
            if (command.Connector != null)
            {
                Nack(command.CommandId, "connector_unsupported");
                return false;
            }
            if (_journalSet.Contains(command.CommandId))
            {
                // Ran before but the ack was lost: ack again, never run twice
                Ack(command.CommandId);
                return false;
            }
            var id = command.Identity?.Value ?? command.Player;
            var isSteam = command.Identity?.Type == "steam64";
            if (isSteam && (id == null || !SteamId64.IsMatch(id)))
            {
                Nack(command.CommandId, "player_identity_invalid");
                return false;
            }

            var online = string.IsNullOrEmpty(id)
                ? null
                : OnlinePlayers().FirstOrDefault(p => p.SteamId64 == id || string.Equals(p.Name, id, StringComparison.OrdinalIgnoreCase));
            var needsOnline = !string.IsNullOrEmpty(id) &&
                              (command.RequireOnline == true || _config.OnlineOnly || UsesAny(command.Command ?? "", OnlineVariables));
            if (needsOnline && online == null)
            {
                // Not an error: no ack, the backend hands it out again after the ack timeout
                if (_config.Debug) Puts($"[Crafter] {command.CommandId} waits for the player to come online.");
                return false;
            }

            var values = new Dictionary<string, string>
            {
                ["player_id"] = id,
                ["steamid64"] = isSteam ? id : null,
                ["username"] = online?.Name ?? command.Player,
                ["player_name"] = online?.Name,
                ["userid"] = null,
            };
            string failure;
            var rendered = Render(command.Command ?? "", values, out failure);
            if (rendered == null)
            {
                Nack(command.CommandId, failure);
                PrintWarning($"[Crafter] {command.CommandId} rejected ({failure}).");
                return false;
            }

            try
            {
                ConsoleSystem.Run(ConsoleSystem.Option.Server, rendered);
            }
            catch (Exception error)
            {
                Nack(command.CommandId, "command_failed");
                PrintWarning($"[Crafter] {command.CommandId} failed: {error.GetType().Name}.");
                return false;
            }
            AddToJournal(command.CommandId);
            Ack(command.CommandId);
            Puts($"[Crafter] Delivered {command.CommandId}.");
            return true;
        }

        private void Ack(string commandId) =>
            _acks.Add(new Dictionary<string, string> { ["commandId"] = commandId, ["status"] = "executed" });

        private void Nack(string commandId, string reason) =>
            _nacks.Add(new Dictionary<string, string> { ["commandId"] = commandId, ["reason"] = reason });

        private static bool UsesAny(string template, string[] names)
        {
            foreach (Match match in Token.Matches(template))
                if (Array.IndexOf(names, match.Groups[1].Value) >= 0) return true;
            return false;
        }

        private static bool IsSafeValue(string value)
        {
            foreach (var ch in value)
            {
                if (ch == '"' || ch == '\'' || ch == ';' || ch == '\\' || char.IsControl(ch)) return false;
                if (ch == '\u2028' || ch == '\u2029' || ch == '\u0085') return false; // Unicode line breaks
            }
            return true;
        }

        /// <summary>One-pass {variable} rendering (protocol section 5); unknown tokens stay as they are.</summary>
        private static string Render(string template, Dictionary<string, string> values, out string failure)
        {
            failure = null;
            var output = new StringBuilder(template.Length + 32);
            var last = 0;
            foreach (Match match in Token.Matches(template))
            {
                string value;
                if (!values.TryGetValue(match.Groups[1].Value, out value)) continue;
                if (value == null)
                {
                    failure = "unknown_variable";
                    return null;
                }
                if (value.Length == 0 || !IsSafeValue(value))
                {
                    failure = "unsafe_variable";
                    return null;
                }
                output.Append(template, last, match.Index - last).Append(value);
                last = match.Index + match.Length;
            }
            output.Append(template, last, template.Length - last);
            return output.ToString();
        }

        #endregion

        #region Journal

        private void LoadJournal()
        {
            try
            {
                _journal = Interface.Oxide.DataFileSystem.ReadObject<List<string>>(JournalFile) ?? new List<string>();
            }
            catch
            {
                _journal = new List<string>();
            }
            _journalSet = new HashSet<string>(_journal);
        }

        private void AddToJournal(string commandId)
        {
            if (!_journalSet.Add(commandId)) return;
            _journal.Add(commandId);
            while (_journal.Count > JournalCapacity)
            {
                _journalSet.Remove(_journal[0]);
                _journal.RemoveAt(0);
            }
            Interface.Oxide.DataFileSystem.WriteObject(JournalFile, _journal);
        }

        #endregion
    }
}
