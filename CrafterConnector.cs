#if CARBON
using System.Collections.Concurrent;
using System.IO;
using System.Net.WebSockets;
using System.Threading;
using System.Threading.Tasks;
#endif
using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Text.RegularExpressions;
using Newtonsoft.Json;
using Newtonsoft.Json.Linq;
using Oxide.Core;
using Oxide.Core.Libraries;
using Oxide.Core.Plugins;

namespace Oxide.Plugins
{
    /// <summary>
    /// Crafter connector for Rust (uMod / Oxide, Carbon). Delivers Crafter store purchases following
    /// docs/architecture/game-connectors.md (backend repository): link code + server token, WebSocket protocol 3 with
    /// automatic HTTP long-poll fallback, {variables}, online-only mode, ack / nack with a local journal and an
    /// in-flight set so a command never runs twice.
    ///
    /// Oxide plugins cannot use System.Net / System.Threading, so on Oxide the WebSocket comes from the optional
    /// Oxide.Ext.CrafterConnect extension (rust/extension); without it the plugin uses HTTP long-poll through
    /// webrequest. Carbon has no sandbox, so there the plugin opens the WebSocket itself. Everything protocol-related
    /// runs on the main thread: socket events are drained by a 100 ms timer.
    /// </summary>
    [Info("Crafter Connector", "Crafter", "1.1.0")]
    [Description("Delivers Crafter store purchases to this Rust server")]
    public class CrafterConnector : RustPlugin
    {
        private const string Game = "rust";
        private const string ConnectorVersion = "1.1.0";
        private const string JournalFile = "CrafterConnector/executed";
        private const int JournalCapacity = 2000;
        private const float HeartbeatSeconds = 30f;
        private const float MaxBackoffSeconds = 300f;
        private const int LongPollWaitSeconds = 25;
        private const int MaxHeld = 1000;
        private const double WelcomeTimeoutSeconds = 10;
        private const double AckBatchSeconds = 0.25;
        private const double AckResponseTimeoutSeconds = 10;

        private static readonly Regex Token = new Regex(@"\{([a-z0-9_]+)\}", RegexOptions.Compiled);
        private static readonly Regex SteamId64 = new Regex(@"^7656119\d{10}$", RegexOptions.Compiled);
        private static readonly string[] OnlineVariables = { "player_name", "userid" };
        private static readonly System.Random Jitter = new System.Random();

        #region Config

        private class PluginConfig
        {
            [JsonProperty("apiUrl")]
            public string ApiUrl = "https://api.crafter.net.tr";

            [JsonProperty("serverToken")]
            public string ServerToken = "";

            [JsonProperty("serverId")]
            public string ServerId = "";

            [JsonProperty("transport")]
            public string Transport = "auto";

            [JsonProperty("pollIntervalSeconds")]
            public int PollIntervalSeconds = 10;

            [JsonProperty("onlineOnly")]
            public bool OnlineOnly = true;

            [JsonProperty("commandDelayMs")]
            public int CommandDelayMs = 250;

            [JsonProperty("allowConsole")]
            public bool AllowConsole = false;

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

        private string WebSocketUrl
        {
            get
            {
                var api = ApiUrl;
                if (api.StartsWith("https://", StringComparison.OrdinalIgnoreCase)) api = "wss://" + api.Substring(8);
                else if (api.StartsWith("http://", StringComparison.OrdinalIgnoreCase)) api = "ws://" + api.Substring(7);
                return api + "/website/plugin/wss?protocol=3";
            }
        }

        private bool UseWebSocket => !string.Equals((_config.Transport ?? "").Trim(), "http", StringComparison.OrdinalIgnoreCase);

        private bool Linked => !string.IsNullOrWhiteSpace(_config.ServerToken);

        private string Platform => IsCarbon() ? "carbon" : "oxide";

        private string UserAgent => $"CrafterConnector/{ConnectorVersion} ({Game}; {Platform})";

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
            [JsonProperty("nextPollMs")] public int? NextPollMs;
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

        private class WorkItem
        {
            public PendingCommand Command;

            /// <summary>Already in the in-flight set (released from the held list).</summary>
            public bool Claimed;
        }

        /// <summary>An ack or nack waiting until a transport confirmed it.</summary>
        private class OutboxEntry
        {
            public string CommandId;
            public bool IsNack;
            public string Status;

            /// <summary>Which send carries it right now (null = waiting).</summary>
            public string SentIn;
        }

        private class AckMessage
        {
            public List<OutboxEntry> Batch;
            public DateTime SentUtc;
        }

        private enum TransportMode
        {
            Off,
            WebSocket,
            Http,
        }

        #endregion

        #region State

        // Delivery
        private readonly Queue<WorkItem> _work = new Queue<WorkItem>();
        private readonly List<OutboxEntry> _outbox = new List<OutboxEntry>();
        private readonly HashSet<string> _inFlight = new HashSet<string>();
        private readonly List<PendingCommand> _held = new List<PendingCommand>();
        private List<string> _journal = new List<string>();
        private HashSet<string> _journalSet = new HashSet<string>();
        private bool _processing;
        private bool _pollAfterWork;
        private bool _revoked;

        // Transport
        private TransportMode _mode = TransportMode.Off;
        private ISocket _socket;
        private bool _socketChecked;
        private Timer _pumpTimer;
        private int _socketId;
        private bool _socketOpen;
        private bool _welcomed;
        private DateTime _helloSentAt = DateTime.MaxValue;
        private DateTime _welcomedAt;
        private DateTime _lastInbound;
        private DateTime _lastPing;
        private DateTime _nextConnectAt = DateTime.MinValue;
        private DateTime _nextProbeAt = DateTime.MaxValue;
        private DateTime _ackDueAt = DateTime.MaxValue;
        private int _attempt;
        private int _handshakeFailures;
        private double _intervalSeconds = 25;
        private double _timeoutSeconds = 75;
        private int _maxBatch = 100;
        private int _maxMessageBytes = 65536;
        private double _rate = 20;
        private double _burst = 60;
        private double _tokens = 60;
        private DateTime _tokensAt = DateTime.UtcNow;
        private string _identityType = "steam64";
        private string _sessionId;
        private int _messageCounter;
        private readonly HashSet<string> _accepted = new HashSet<string>();
        private readonly HashSet<string> _reported = new HashSet<string>();
        private readonly Dictionary<string, AckMessage> _ackMessages = new Dictionary<string, AckMessage>();
        private readonly Queue<string> _outgoing = new Queue<string>();

        // HTTP long-poll
        private Timer _heartbeatTimer;
        private bool _httpRunning;
        private bool _httpStopAfterPoll;
        private bool _pollInFlight;
        private bool _ackRequestInFlight;
        private bool _helloSent;
        private float _backoffSeconds;
        private readonly List<Dictionary<string, object>> _httpPlayerEvents = new List<Dictionary<string, object>>();

        #endregion

        #region Lifecycle

        private void OnServerInitialized()
        {
            LoadJournal();
            StartDelivery();
        }

        private void Unload()
        {
            StopAll();
        }

        private void StartDelivery()
        {
            StopAll();
            _revoked = false;
            if (!Linked)
            {
                PrintWarning("[Crafter] Not linked yet. Create a link code in the Crafter panel and run: crafter.connect <CODE>");
                return;
            }
            if (!_socketChecked)
            {
                _socket = CreateSocket();
                _socketChecked = true;
            }
            _attempt = 0;
            _handshakeFailures = 0;
            if (UseWebSocket && _socket != null)
            {
                _mode = TransportMode.WebSocket;
                _nextConnectAt = DateTime.MinValue;
            }
            else
            {
                if (UseWebSocket)
                    PrintWarning("[Crafter] Oxide.Ext.CrafterConnect is not installed, so this server uses HTTP long-poll. Install the extension for the WebSocket transport (see the connector README).");
                _mode = TransportMode.Http;
                _nextProbeAt = DateTime.MaxValue;
                StartHttp();
            }
            _pumpTimer = timer.Every(0.1f, Pump);
            var transport = _mode == TransportMode.WebSocket ? "websocket with http fallback" : "http long-poll";
            Puts($"[Crafter] Delivery started (token {TokenPrefix(_config.ServerToken)}, transport {transport}, online-only {_config.OnlineOnly}).");
        }

        private void StopAll()
        {
            _pumpTimer?.Destroy();
            _pumpTimer = null;
            StopHttpNow();
            if (_socketId != 0 && _socket != null) _socket.Close(_socketId, 1000, "shutdown");
            EndSessionState();
            _mode = TransportMode.Off;
            _inFlight.Clear();
            _held.Clear();
            _work.Clear();
            _processing = false;
            _pollAfterWork = false;
        }

        private void Revoke()
        {
            if (_revoked) return;
            _revoked = true;
            PrintError("[Crafter] The server token was revoked (server removed or reconnected). Run crafter.connect with a new link code.");
            StopAll();
        }

        private void OnPlayerConnected(BasePlayer player)
        {
            if (player == null || !Linked || _revoked) return;
            var online = new OnlinePlayer { SteamId64 = player.UserIDString, Name = player.displayName ?? "" };
            if (_welcomed) SendPlayerEvent("player.join", online);
            else if (_mode == TransportMode.Http) QueueHttpPlayerEvent("player_join", online);
            ReleaseHeld();
        }

        private void OnPlayerDisconnected(BasePlayer player, string reason)
        {
            if (player == null || !Linked || _revoked) return;
            var online = new OnlinePlayer { SteamId64 = player.UserIDString, Name = player.displayName ?? "" };
            if (_welcomed) SendPlayerEvent("player.quit", online);
            else if (_mode == TransportMode.Http) QueueHttpPlayerEvent("player_left", online);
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
                ["platform"] = Platform,
                ["pluginVersion"] = ConnectorVersion,
                ["protocol"] = 3,
                ["transport"] = UseWebSocket ? "ws" : "http_poll",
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
            arg.ReplyWith($"[Crafter] v{ConnectorVersion} ({Platform}), linked: {Linked} " +
                          $"(token {TokenPrefix(_config.ServerToken)}), transport: {TransportStatus()}, queued: {_work.Count}, " +
                          $"held: {_held.Count}, unconfirmed acks: {_outbox.Count}");
        }

        private string TransportStatus()
        {
            if (_revoked) return "stopped (token revoked)";
            switch (_mode)
            {
                case TransportMode.WebSocket:
                    return _welcomed ? $"websocket (session {_sessionId ?? "?"})" : "websocket (connecting)";
                case TransportMode.Http:
                    if (_socket == null && UseWebSocket) return "http long-poll (extension not installed)";
                    if (!UseWebSocket) return "http long-poll (transport: http)";
                    var minutes = (_nextProbeAt - DateTime.UtcNow).TotalMinutes;
                    return minutes > 0 && minutes < 1440
                        ? $"http long-poll (WebSocket retry in {(int)Math.Ceiling(minutes)} min)"
                        : "http long-poll (trying WebSocket)";
                default:
                    return "stopped";
            }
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

        #region WebSocket (protocol 3)

        private void Pump()
        {
            if (_revoked || !Linked || _socket == null) return;
            foreach (var line in _socket.Drain())
            {
                OnSocketEvent(line);
                if (_revoked) return;
            }
            var now = DateTime.UtcNow;
            if (_socketId == 0)
            {
                if (_mode == TransportMode.WebSocket && now >= _nextConnectAt) OpenSocket();
                else if (_mode == TransportMode.Http && UseWebSocket && now >= _nextProbeAt) OpenSocket();
                return;
            }
            if (!_welcomed)
            {
                if (_socketOpen && (now - _helloSentAt).TotalSeconds > WelcomeTimeoutSeconds)
                {
                    AbortSocket();
                    OnSessionEnded(null, "no welcome within 10 s");
                    return;
                }
                SendQueued();
                return;
            }
            if ((now - _lastInbound).TotalSeconds > _timeoutSeconds)
            {
                PrintWarning($"[Crafter] No message from the backend for {(int)_timeoutSeconds} s; reconnecting.");
                AbortSocket();
                OnSessionEnded(null, "no message for " + (int)_timeoutSeconds + " s");
                return;
            }
            if ((now - _lastPing).TotalSeconds >= _intervalSeconds) SendPing();
            ExpireAckMessages(now);
            if (now >= _ackDueAt) FlushAcksOverSocket();
            SendQueued();
        }

        private void OpenSocket()
        {
            EndSessionState();
            var id = _socket.Open(WebSocketUrl, _config.ServerToken, UserAgent, 10000);
            if (id <= 0)
            {
                OnSessionEnded(null, "the socket could not be opened");
                return;
            }
            _socketId = id;
        }

        private void AbortSocket()
        {
            if (_socketId != 0) _socket.Close(_socketId, 1000, "reconnect");
        }

        /// <summary>Clears everything that belongs to one socket; unconfirmed acks go back to the outbox.</summary>
        private void EndSessionState()
        {
            if (_socketId != 0) ReturnCarrier("ws" + _socketId + ":");
            _socketId = 0;
            _socketOpen = false;
            _welcomed = false;
            _helloSentAt = DateTime.MaxValue;
            _ackMessages.Clear();
            _outgoing.Clear();
            _accepted.Clear();
            _reported.Clear();
            _ackDueAt = DateTime.MaxValue;
        }

        private void OnSocketEvent(string line)
        {
            var parts = line.Split(new[] { '|' }, 3);
            int id;
            if (parts.Length < 2 || !int.TryParse(parts[0], out id) || id != _socketId) return;
            switch (parts[1])
            {
                case "open":
                    _socketOpen = true;
                    SendHello();
                    _helloSentAt = DateTime.UtcNow;
                    SendQueued();
                    break;
                case "message":
                    if (parts.Length == 3) OnMessage(parts[2]);
                    break;
                case "close":
                    var rest = parts.Length == 3 ? parts[2].Split(new[] { '|' }, 2) : new string[0];
                    int code;
                    int? closeCode = rest.Length > 0 && int.TryParse(rest[0], out code) && code > 0 ? code : (int?)null;
                    var reason = rest.Length > 1 ? rest[1] : "";
                    OnSessionEnded(closeCode, closeCode == null ? reason : null);
                    break;
            }
        }

        private JObject NewMessage(string type, JObject data = null, string re = null, string name = null, string id = null)
        {
            var message = new JObject
            {
                ["v"] = 3,
                ["type"] = type,
                ["id"] = id ?? NextMessageId(),
                ["ts"] = (long)(DateTime.UtcNow - new DateTime(1970, 1, 1, 0, 0, 0, DateTimeKind.Utc)).TotalMilliseconds,
            };
            if (re != null) message["re"] = re;
            if (name != null) message["name"] = name;
            message["data"] = data ?? new JObject();
            return message;
        }

        private string NextMessageId() => "c" + (++_messageCounter);

        /// <summary>Queues one message; the pump sends it within the rate limit (20/s, burst 60).</summary>
        private bool Send(JObject message)
        {
            var text = message.ToString(Formatting.None);
            if (Encoding.UTF8.GetByteCount(text) > _maxMessageBytes)
            {
                PrintWarning($"[Crafter] Not sending a {(string)message["type"]} message above {_maxMessageBytes} bytes.");
                return false;
            }
            _outgoing.Enqueue(text);
            return true;
        }

        private void SendQueued()
        {
            if (_socketId == 0 || !_socketOpen) return;
            var now = DateTime.UtcNow;
            _tokens = Math.Min(_burst, _tokens + (now - _tokensAt).TotalSeconds * _rate);
            _tokensAt = now;
            while (_outgoing.Count > 0 && _tokens >= 1)
            {
                _tokens -= 1;
                _socket.Send(_socketId, _outgoing.Dequeue());
            }
        }

        private void SendHello()
        {
            var resume = TakeOutbox(100, 100, "ws" + _socketId + ":resume");
            var capabilities = new JArray("players", "player_online", "server_status");
            if (_config.AllowConsole) capabilities.Add("console");
            var data = new JObject
            {
                ["protocol"] = new JObject { ["min"] = 3, ["max"] = 3 },
                ["game"] = Game,
                ["platform"] = Platform,
                ["pluginVersion"] = ConnectorVersion,
                ["gameVersion"] = Rust.Protocol.network.ToString(),
                ["maxPlayers"] = ConVar.Server.maxplayers,
                ["capabilities"] = capabilities,
                ["onlineOnly"] = _config.OnlineOnly,
                ["resume"] = AckBody(resume),
            };
            Send(NewMessage("hello", data));
        }

        private static JObject AckBody(List<OutboxEntry> batch)
        {
            var acks = new JArray();
            var nacks = new JArray();
            foreach (var entry in batch)
            {
                if (entry.IsNack) nacks.Add(new JObject { ["commandId"] = entry.CommandId, ["reason"] = entry.Status });
                else acks.Add(new JObject { ["commandId"] = entry.CommandId, ["status"] = entry.Status });
            }
            return new JObject { ["acks"] = acks, ["nacks"] = nacks };
        }

        private void OnMessage(string text)
        {
            JObject message;
            try
            {
                message = JObject.Parse(text);
            }
            catch (Exception)
            {
                if (_config.Debug) Puts("[Crafter] Ignored a message that is not JSON.");
                return;
            }
            _lastInbound = DateTime.UtcNow;
            var type = message.Value<string>("type");
            var id = message.Value<string>("id");
            var version = message["v"]?.Type == JTokenType.Integer ? message.Value<int>("v") : 0;
            if (version != 3 || string.IsNullOrEmpty(type) || string.IsNullOrEmpty(id)) return;
            var data = message["data"] as JObject ?? new JObject();

            if (!_welcomed)
            {
                if (type == "welcome") OnWelcome(data);
                else if (type == "error") LogBackendError(data);
                return;
            }
            switch (type)
            {
                case "command":
                    OnCommand(data);
                    break;
                case "ping":
                    Send(NewMessage("pong", re: id));
                    break;
                case "pong":
                    break;
                case "response":
                    OnResponse(message.Value<string>("re"), data);
                    break;
                case "request":
                    OnRequest(id, message.Value<string>("name"), data);
                    break;
                case "error":
                    LogBackendError(data);
                    break;
                default:
                    // event (connectors.config, settings.updated) and unknown types: not used by this connector
                    if (_config.Debug) Puts($"[Crafter] Ignored {type} {message.Value<string>("name")}.");
                    break;
            }
        }

        private void LogBackendError(JObject data)
        {
            var code = data.Value<string>("code") ?? "?";
            if (code == "server_token_invalid") return; // close 4001 follows and is logged once
            PrintWarning($"[Crafter] The backend rejected a message ({code}).");
        }

        private void OnWelcome(JObject data)
        {
            var now = DateTime.UtcNow;
            _welcomed = true;
            _welcomedAt = now;
            _lastInbound = now;
            _lastPing = now;
            _sessionId = data.Value<string>("sessionId");
            _identityType = data.Value<string>("identityType") ?? "steam64";
            _accepted.Clear();
            var accepted = data["capabilities"] as JArray;
            if (accepted != null)
                foreach (var cap in accepted) _accepted.Add(cap.ToString());
            var heartbeat = data["heartbeat"] as JObject;
            if (heartbeat != null)
            {
                var interval = heartbeat.Value<long?>("intervalMs");
                var timeout = heartbeat.Value<long?>("timeoutMs");
                if (interval > 0) _intervalSeconds = interval.Value / 1000.0;
                if (timeout > 0) _timeoutSeconds = timeout.Value / 1000.0;
            }
            var limits = data["limits"] as JObject;
            if (limits != null)
            {
                _maxBatch = Math.Max(1, limits.Value<int?>("maxBatch") ?? _maxBatch);
                _maxMessageBytes = Math.Max(1024, limits.Value<int?>("maxMessageBytes") ?? _maxMessageBytes);
                _rate = Math.Max(1, limits.Value<int?>("ratePerSecond") ?? (int)_rate);
                _burst = Math.Max(1, limits.Value<int?>("burst") ?? (int)_burst);
                _tokens = Math.Min(_tokens, _burst);
            }
            ConfirmCarrier("ws" + _socketId + ":resume");

            if (_mode == TransportMode.Http)
            {
                _mode = TransportMode.WebSocket;
                StopHttpAfterPoll();
                Puts("[Crafter] WebSocket is back; leaving HTTP long-poll mode.");
            }
            _handshakeFailures = 0;
            Puts($"[Crafter] Connected over WebSocket (session {_sessionId ?? "?"}).");
            if (_accepted.Contains("players")) SendSnapshot(OnlinePlayers());
            _ackDueAt = now;
            ReleaseHeld();
        }

        /// <summary>Section 9.11 / 9.12: what to do after a socket ended.</summary>
        private void OnSessionEnded(int? closeCode, string failure)
        {
            var wasWelcomed = _welcomed;
            var uptime = DateTime.UtcNow - _welcomedAt;
            var probe = _mode == TransportMode.Http;
            EndSessionState();
            var code = closeCode ?? 1006;
            var described = failure ?? "code " + code;

            if (code == 4001)
            {
                Revoke();
                return;
            }
            if (probe)
            {
                _nextProbeAt = DateTime.UtcNow.AddMinutes(code == 4004 ? 30 : 5);
                if (_config.Debug) Puts($"[Crafter] WebSocket probe failed ({described}); staying on HTTP.");
                return;
            }
            if (code == 4004)
            {
                PrintWarning("[Crafter] The backend does not support WebSocket protocol 3; using HTTP long-poll and trying again in 30 min.");
                SwitchToHttp(30);
                return;
            }
            var handshakeFailure = !wasWelcomed && (closeCode == null || closeCode < 4000 || closeCode > 4999);
            if (handshakeFailure)
            {
                if (++_handshakeFailures >= 3)
                {
                    PrintWarning($"[Crafter] WebSocket unavailable ({described}); using HTTP long-poll and trying the WebSocket again every 5 min.");
                    SwitchToHttp(5);
                    return;
                }
            }
            else
            {
                _handshakeFailures = 0;
            }

            if (wasWelcomed && uptime.TotalSeconds >= 60) _attempt = 0;
            _attempt++;
            var delay = Math.Min(60.0, Math.Pow(2, Math.Min(_attempt - 1, 10))) * (0.5 + Jitter.NextDouble() * 0.5);
            switch (code)
            {
                case 4003:
                    delay = 300;
                    PrintWarning("[Crafter] The store is unavailable (licence, plan or account state); trying again in 5 min.");
                    break;
                case 4008:
                    delay = Math.Max(delay, 30);
                    PrintWarning("[Crafter] Rate limited by the Crafter API; reconnecting in 30 s.");
                    break;
                case 4009:
                    delay = Math.Max(delay, 60);
                    PrintWarning("[Crafter] Another process connected with the same server token (session replaced). Make sure only one server uses this token.");
                    break;
                case 4013:
                    delay = Math.Max(delay, 60);
                    PrintWarning("[Crafter] Too many sessions for this store; reconnecting in 60 s.");
                    break;
                case 4029:
                    delay = Math.Max(delay, 5);
                    break;
                case 4000:
                    PrintWarning("[Crafter] The backend closed the WebSocket with a protocol error (4000); reconnecting.");
                    break;
            }
            _nextConnectAt = DateTime.UtcNow.AddSeconds(delay);
            if (wasWelcomed || _config.Debug)
                Puts($"[Crafter] WebSocket closed ({described}); reconnecting in {Math.Max(1, (int)Math.Round(delay))}s.");
        }

        private void SwitchToHttp(int probeMinutes)
        {
            _mode = TransportMode.Http;
            _attempt = 0;
            _handshakeFailures = 0;
            _nextProbeAt = DateTime.UtcNow.AddMinutes(probeMinutes);
            StartHttp();
        }

        private void OnCommand(JObject data)
        {
            PendingCommand command;
            try
            {
                command = data.ToObject<PendingCommand>();
            }
            catch (Exception)
            {
                command = null;
            }
            if (string.IsNullOrEmpty(command?.CommandId))
            {
                if (_config.Debug) Puts("[Crafter] Ignored a command without commandId.");
                return;
            }
            _work.Enqueue(new WorkItem { Command = command });
            if (!_processing) ProcessNext();
        }

        private void OnResponse(string re, JObject data)
        {
            AckMessage sent;
            if (re == null || !_ackMessages.TryGetValue(re, out sent)) return;
            _ackMessages.Remove(re);
            if (data.Value<bool?>("ok") == true)
            {
                foreach (var entry in sent.Batch) _outbox.Remove(entry);
            }
            else
            {
                foreach (var entry in sent.Batch) entry.SentIn = null;
                ScheduleAckFlush();
            }
        }

        private void SendPing()
        {
            _lastPing = DateTime.UtcNow;
            var online = OnlinePlayers();
            Send(NewMessage("ping", new JObject { ["online"] = online.Count, ["maxPlayers"] = ConVar.Server.maxplayers }));
            // Missed a join / quit: send the full list again
            if (_accepted.Contains("players") && !SameAsReported(online)) SendSnapshot(online);
        }

        private JObject PlayerJson(OnlinePlayer player) => new JObject
        {
            ["identity"] = new JObject { ["type"] = _identityType, ["value"] = player.SteamId64 },
            ["name"] = player.Name,
        };

        private void SendPlayerEvent(string name, OnlinePlayer player)
        {
            if (!_accepted.Contains("players") || string.IsNullOrEmpty(player.SteamId64)) return;
            if (name == "player.join") _reported.Add(player.SteamId64);
            else _reported.Remove(player.SteamId64);
            Send(NewMessage("event", PlayerJson(player), name: name));
        }

        private bool SameAsReported(List<OnlinePlayer> online) =>
            _reported.SetEquals(online.Where(p => !string.IsNullOrEmpty(p.SteamId64)).Select(p => p.SteamId64));

        private void SendSnapshot(List<OnlinePlayer> online)
        {
            var players = online.Where(p => !string.IsNullOrEmpty(p.SteamId64)).Take(1000).ToList();
            _reported.Clear();
            foreach (var player in players) _reported.Add(player.SteamId64);
            var count = players.Count;
            while (true)
            {
                var list = new JArray();
                foreach (var player in players.Take(count)) list.Add(PlayerJson(player));
                var message = NewMessage("event", new JObject { ["players"] = list, ["maxPlayers"] = ConVar.Server.maxplayers }, name: "players.snapshot");
                if (count == 0 || Encoding.UTF8.GetByteCount(message.ToString(Formatting.None)) <= _maxMessageBytes)
                {
                    Send(message);
                    return;
                }
                count /= 2;
            }
        }

        private void ScheduleAckFlush()
        {
            var due = DateTime.UtcNow.AddSeconds(AckBatchSeconds);
            if (due < _ackDueAt) _ackDueAt = due;
        }

        private void FlushAcksOverSocket()
        {
            _ackDueAt = DateTime.MaxValue;
            while (true)
            {
                var id = NextMessageId();
                var batch = TakeOutbox(_maxBatch, _maxBatch, "ws" + _socketId + ":" + id);
                if (batch.Count == 0) return;
                _ackMessages[id] = new AckMessage { Batch = batch, SentUtc = DateTime.UtcNow };
                if (Send(NewMessage("ack", AckBody(batch), id: id))) continue;
                _ackMessages.Remove(id);
                foreach (var entry in batch) entry.SentIn = null;
                return;
            }
        }

        /// <summary>Ack messages without a response in time go back to the outbox (acks are idempotent).</summary>
        private void ExpireAckMessages(DateTime now)
        {
            if (_ackMessages.Count == 0) return;
            var expired = _ackMessages.Where(p => (now - p.Value.SentUtc).TotalSeconds > AckResponseTimeoutSeconds).Select(p => p.Key).ToList();
            foreach (var id in expired)
            {
                foreach (var entry in _ackMessages[id].Batch) entry.SentIn = null;
                _ackMessages.Remove(id);
            }
            if (expired.Count > 0) ScheduleAckFlush();
        }

        #endregion

        #region Requests (backend → connector)

        private string CapabilityOf(string method)
        {
            switch (method)
            {
                case "player.online": return "player_online";
                case "players.list": return "players";
                case "server.status": return "server_status";
                case "console.exec": return _config.AllowConsole ? "console" : null;
                default: return null;
            }
        }

        private void OnRequest(string id, string name, JObject data)
        {
            JObject reply;
            try
            {
                reply = new JObject { ["ok"] = true, ["result"] = Answer(name ?? "", data) };
            }
            catch (RequestFailure failure)
            {
                reply = Failure(failure.Code, failure.Message);
            }
            catch (Exception error)
            {
                reply = Failure("failed", error.GetType().Name);
            }
            Send(NewMessage("response", reply, re: id));
        }

        private class RequestFailure : Exception
        {
            public readonly string Code;

            public RequestFailure(string code, string message) : base(message)
            {
                Code = code;
            }
        }

        private static JObject Failure(string code, string message) => new JObject
        {
            ["ok"] = false,
            ["error"] = new JObject { ["code"] = code, ["message"] = message },
        };

        private JObject Answer(string name, JObject data)
        {
            var capability = CapabilityOf(name);
            if (capability == null) throw new RequestFailure("unknown_method", name + " is not supported");
            if (!_accepted.Contains(capability)) throw new RequestFailure("capability_missing", capability + " was not accepted for this session");
            switch (name)
            {
                case "player.online":
                {
                    var id = (data["identity"] as JObject)?.Value<string>("value");
                    if (string.IsNullOrEmpty(id)) throw new RequestFailure("invalid_params", "identity.value is required");
                    var player = FindOnline(id);
                    var result = new JObject { ["online"] = player != null };
                    if (player != null) result["name"] = player.Name;
                    return result;
                }
                case "players.list":
                {
                    var list = new JArray();
                    foreach (var player in OnlinePlayers().Take(1000)) list.Add(PlayerJson(player));
                    return new JObject { ["players"] = list, ["maxPlayers"] = ConVar.Server.maxplayers };
                }
                case "server.status":
                    return new JObject
                    {
                        ["online"] = BasePlayer.activePlayerList.Count,
                        ["maxPlayers"] = ConVar.Server.maxplayers,
                        ["gameVersion"] = Rust.Protocol.network.ToString(),
                        ["map"] = ConVar.Server.level,
                        ["uptimeSeconds"] = (long)UnityEngine.Time.realtimeSinceStartup,
                    };
                case "console.exec":
                {
                    var command = data.Value<string>("command");
                    if (!IsSafeConsoleInput(command)) throw new RequestFailure("invalid_params", "command must be one line without control characters");
                    var output = ConsoleSystem.Run(ConsoleSystem.Option.Server.Quiet(), command.Trim()) ?? "";
                    Puts("[Crafter] Ran a console command from the Crafter panel.");
                    return ConsoleResult(output.Replace("\r", "").Split('\n'));
                }
                default:
                    throw new RequestFailure("unknown_method", name + " is not supported");
            }
        }

        private static bool IsSafeConsoleInput(string command)
        {
            if (string.IsNullOrWhiteSpace(command) || command.Length > 512) return false;
            foreach (var ch in command)
                if (char.IsControl(ch) || ch == (char)0x2028 || ch == (char)0x2029 || ch == (char)0x0085) return false;
            return true;
        }

        /// <summary>At most 200 lines and 16 KiB.</summary>
        private static JObject ConsoleResult(string[] lines)
        {
            var output = new JArray();
            var bytes = 0;
            var truncated = false;
            var count = lines.Length;
            while (count > 0 && lines[count - 1].Length == 0) count--; // trailing newline
            for (var i = 0; i < count; i++)
            {
                var size = Encoding.UTF8.GetByteCount(lines[i]);
                if (output.Count >= 200 || bytes + size > 16 * 1024)
                {
                    truncated = true;
                    break;
                }
                output.Add(lines[i]);
                bytes += size;
            }
            return new JObject { ["output"] = output, ["truncated"] = truncated };
        }

        #endregion

        #region HTTP long-poll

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
                Revoke();
                return false;
            }
            _backoffSeconds = _backoffSeconds <= 0 ? 5f : Math.Min(_backoffSeconds * 2, MaxBackoffSeconds);
            _backoffSeconds = Math.Max(_backoffSeconds, Math.Max(5, _config.PollIntervalSeconds));
            PrintWarning($"[Crafter] {what} failed (HTTP {status}); retrying in {(int)_backoffSeconds}s.");
            return false;
        }

        private void StartHttp()
        {
            _httpStopAfterPoll = false;
            if (_httpRunning) return; // still finishing its last poll after a switch: keep it
            _httpRunning = true;
            _helloSent = false;
            _backoffSeconds = 0;
            _heartbeatTimer?.Destroy();
            _heartbeatTimer = timer.Every(HeartbeatSeconds, Heartbeat);
            Heartbeat();
            NextPoll(0);
        }

        /// <summary>Back on the WebSocket: the current long poll finishes and its commands run, then HTTP stops.</summary>
        private void StopHttpAfterPoll()
        {
            _httpStopAfterPoll = true;
            _heartbeatTimer?.Destroy();
            _heartbeatTimer = null;
            if (!_pollInFlight && !_pollAfterWork) _httpRunning = false;
        }

        private void StopHttpNow()
        {
            _httpRunning = false;
            _httpStopAfterPoll = false;
            _heartbeatTimer?.Destroy();
            _heartbeatTimer = null;
        }

        private void NextPoll(float delaySeconds)
        {
            if (!_httpRunning || _revoked) return;
            if (_httpStopAfterPoll)
            {
                _httpRunning = false;
                return;
            }
            if (delaySeconds > 0) timer.Once(delaySeconds, Poll);
            else NextTick(Poll);
        }

        private void Heartbeat()
        {
            if (!Linked || _revoked || !_httpRunning) return;
            var events = new List<object>();
            if (!_helloSent)
            {
                events.Add(new Dictionary<string, object>
                {
                    ["event"] = "hello",
                    ["data"] = new Dictionary<string, object>
                    {
                        ["platform"] = Platform,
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
            var players = _httpPlayerEvents.Take(48).ToList();
            events.AddRange(players.Cast<object>());
            webrequest.Enqueue(ApiUrl + "/plugin/v2/events", JsonConvert.SerializeObject(new { events }), (status, _) =>
            {
                if (!HandleStatus(status, "Heartbeat")) return;
                _helloSent = true;
                foreach (var item in players) _httpPlayerEvents.Remove(item);
            }, this, RequestMethod.POST, JsonHeaders(true), 30f);
        }

        private void QueueHttpPlayerEvent(string name, OnlinePlayer player)
        {
            if (_httpPlayerEvents.Count >= 200) _httpPlayerEvents.RemoveAt(0);
            _httpPlayerEvents.Add(new Dictionary<string, object>
            {
                ["event"] = name,
                ["data"] = new Dictionary<string, object> { ["steamId"] = player.SteamId64, ["username"] = player.Name },
            });
        }

        private void Poll()
        {
            if (!Linked || _revoked || !_httpRunning || _pollInFlight) return;
            if (_httpStopAfterPoll)
            {
                _httpRunning = false;
                return;
            }
            if (_outbox.Any(e => e.SentIn == null))
            {
                FlushAcksOverHttp(ok => NextPoll(ok ? 0 : _backoffSeconds));
                return;
            }
            var url = ApiUrl + "/plugin/v2/commands?limit=50&wait=" + LongPollWaitSeconds;
            if (_config.OnlineOnly)
                url += "&players=" + Uri.EscapeDataString(string.Join(",", OnlinePlayers().Select(p => p.SteamId64).Take(200)));
            _pollInFlight = true;
            webrequest.Enqueue(url, null, (status, response) =>
            {
                _pollInFlight = false;
                if (!HandleStatus(status, "Poll"))
                {
                    NextPoll(_backoffSeconds);
                    return;
                }
                _backoffSeconds = 0;
                PollResponse parsed;
                try
                {
                    parsed = JsonConvert.DeserializeObject<PollResponse>(response);
                }
                catch (Exception error)
                {
                    PrintWarning($"[Crafter] Could not read the poll response ({error.GetType().Name}).");
                    NextPoll(Math.Max(5, _config.PollIntervalSeconds));
                    return;
                }
                var commands = parsed?.Commands ?? new List<PendingCommand>();
                var next = Math.Max(0, Math.Min(parsed?.NextPollMs ?? 0, 60000)) / 1000f;
                if (commands.Count == 0)
                {
                    NextPoll(next);
                    return;
                }
                if (_config.Debug) Puts($"[Crafter] {commands.Count} command(s) received.");
                foreach (var command in commands) _work.Enqueue(new WorkItem { Command = command });
                _pollAfterWork = true;
                if (!_processing) ProcessNext();
            }, this, RequestMethod.GET, JsonHeaders(true), 40f);
        }

        private void FlushAcksOverHttp(Action<bool> then)
        {
            if (_ackRequestInFlight)
            {
                then?.Invoke(true);
                return;
            }
            var batch = TakeOutbox(200, 200, "http");
            if (batch.Count == 0)
            {
                then?.Invoke(true);
                return;
            }
            _ackRequestInFlight = true;
            var body = new
            {
                acks = batch.Where(e => !e.IsNack).Select(e => new Dictionary<string, string> { ["commandId"] = e.CommandId, ["status"] = e.Status }).ToList(),
                nacks = batch.Where(e => e.IsNack).Select(e => new Dictionary<string, string> { ["commandId"] = e.CommandId, ["reason"] = e.Status }).ToList(),
            };
            webrequest.Enqueue(ApiUrl + "/plugin/v2/acks", JsonConvert.SerializeObject(body), (status, _) =>
            {
                _ackRequestInFlight = false;
                var ok = HandleStatus(status, "Ack");
                if (ok)
                {
                    _backoffSeconds = 0;
                    foreach (var entry in batch) _outbox.Remove(entry);
                }
                else
                {
                    foreach (var entry in batch) entry.SentIn = null;
                }
                then?.Invoke(ok);
            }, this, RequestMethod.POST, JsonHeaders(true), 30f);
        }

        #endregion

        #region Outbox

        private void Ack(string commandId) => AddToOutbox(commandId, false, "executed");

        private void Nack(string commandId, string reason) => AddToOutbox(commandId, true, reason);

        private void AddToOutbox(string commandId, bool isNack, string status)
        {
            _outbox.Add(new OutboxEntry { CommandId = commandId, IsNack = isNack, Status = status });
            if (_welcomed) ScheduleAckFlush();
        }

        private List<OutboxEntry> TakeOutbox(int maxAcks, int maxNacks, string carrier)
        {
            var taken = new List<OutboxEntry>();
            int acks = 0, nacks = 0;
            foreach (var entry in _outbox)
            {
                if (entry.SentIn != null) continue;
                if (entry.IsNack ? nacks >= maxNacks : acks >= maxAcks) continue;
                if (entry.IsNack) nacks++;
                else acks++;
                entry.SentIn = carrier;
                taken.Add(entry);
            }
            return taken;
        }

        private void ConfirmCarrier(string carrier) => _outbox.RemoveAll(e => e.SentIn == carrier);

        private void ReturnCarrier(string prefix)
        {
            foreach (var entry in _outbox)
                if (entry.SentIn != null && entry.SentIn.StartsWith(prefix, StringComparison.Ordinal)) entry.SentIn = null;
        }

        #endregion

        #region Delivery

        private static List<OnlinePlayer> OnlinePlayers() =>
            BasePlayer.activePlayerList
                .Where(p => p != null && p.IsConnected)
                .Select(p => new OnlinePlayer { SteamId64 = p.UserIDString, Name = p.displayName ?? "" })
                .ToList();

        private static OnlinePlayer FindOnline(string id) =>
            string.IsNullOrEmpty(id)
                ? null
                : OnlinePlayers().FirstOrDefault(p => p.SteamId64 == id || string.Equals(p.Name, id, StringComparison.OrdinalIgnoreCase));

        private void ProcessNext()
        {
            if (_work.Count == 0)
            {
                _processing = false;
                if (_welcomed) ScheduleAckFlush();
                if (_pollAfterWork)
                {
                    _pollAfterWork = false;
                    FlushAcksOverHttp(ok => NextPoll(ok ? 0 : _backoffSeconds));
                }
                return;
            }
            _processing = true;
            var item = _work.Dequeue();
            var ran = false;
            try
            {
                ran = HandleItem(item);
            }
            catch (Exception error)
            {
                PrintError($"[Crafter] {item?.Command?.CommandId} crashed: {error.GetType().Name}.");
            }
            var delay = ran ? Math.Max(0, _config.CommandDelayMs) / 1000f : 0f;
            if (delay > 0) timer.Once(delay, ProcessNext);
            else NextTick(ProcessNext);
        }

        /// <summary>
        /// Dedupe of section 9.5: connector actions are nacked, journaled ids are acked again, ids already in flight
        /// (queued, running or held) are ignored. Returns true when the caller owns the command.
        /// </summary>
        private bool Claim(PendingCommand command)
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
            if (!_inFlight.Add(command.CommandId))
            {
                if (_config.Debug) Puts($"[Crafter] {command.CommandId} is already being handled; duplicate ignored.");
                return false;
            }
            return true;
        }

        /// <summary>Handles one work item; returns true when a console command ran.</summary>
        private bool HandleItem(WorkItem item)
        {
            var command = item.Command;
            if (!item.Claimed && !Claim(command)) return false;
            var keep = false;
            try
            {
                return Run(command, out keep);
            }
            finally
            {
                if (!keep) _inFlight.Remove(command.CommandId);
            }
        }

        private bool Run(PendingCommand command, out bool keep)
        {
            keep = false;
            var id = command.Identity?.Value ?? command.Player;
            var isSteam = command.Identity?.Type == "steam64";
            if (isSteam && (id == null || !SteamId64.IsMatch(id)))
            {
                Nack(command.CommandId, "player_identity_invalid");
                return false;
            }

            var online = FindOnline(id);
            var needsOnline = !string.IsNullOrEmpty(id) &&
                              (command.RequireOnline == true || _config.OnlineOnly || UsesAny(command.Command ?? "", OnlineVariables));
            if (needsOnline && online == null)
            {
                // Not an error: no ack. HTTP: redelivered after the ack timeout. WebSocket: held here until the player
                // joins (redeliveries of it are ignored as in flight).
                if (_config.Debug) Puts($"[Crafter] {command.CommandId} waits for the player to come online.");
                if (_mode != TransportMode.WebSocket) return false;
                if (_held.Count >= MaxHeld)
                {
                    _inFlight.Remove(_held[0].CommandId);
                    _held.RemoveAt(0);
                }
                _held.Add(command);
                keep = true;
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

        /// <summary>Held commands go back to the queue; their player may be online now.</summary>
        private void ReleaseHeld()
        {
            if (_held.Count == 0) return;
            foreach (var command in _held) _work.Enqueue(new WorkItem { Command = command, Claimed = true });
            _held.Clear();
            if (!_processing) ProcessNext();
        }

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
                if (ch == (char)0x2028 || ch == (char)0x2029 || ch == (char)0x0085) return false; // Unicode line breaks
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

        #region Socket

        /// <summary>
        /// A WebSocket pipe: Open returns a socket id (0 = failed); Drain returns "&lt;id&gt;|open",
        /// "&lt;id&gt;|message|&lt;text&gt;" and "&lt;id&gt;|close|&lt;code or -1&gt;|&lt;reason&gt;" events, oldest first.
        /// </summary>
        private interface ISocket
        {
            int Open(string url, string token, string userAgent, int connectTimeoutMs);
            bool Send(int socketId, string text);
            void Close(int socketId, int code, string reason);
            List<string> Drain();
        }

        private ISocket CreateSocket()
        {
#if CARBON
            return new DirectSocket();
#else
            var extension = plugins.Find("CrafterConnectSocket");
            return extension == null ? null : new ExtensionSocket(extension);
#endif
        }

        /// <summary>Oxide: the socket lives in Oxide.Ext.CrafterConnect (the plugin sandbox has no System.Net).</summary>
        private sealed class ExtensionSocket : ISocket
        {
            private static readonly List<string> None = new List<string>();
            private readonly Plugin _extension;

            public ExtensionSocket(Plugin extension)
            {
                _extension = extension;
            }

            public int Open(string url, string token, string userAgent, int connectTimeoutMs)
            {
                var id = _extension.Call("CrafterSocketOpen", url, token, userAgent, connectTimeoutMs);
                return id is int ? (int)id : 0;
            }

            public bool Send(int socketId, string text) => _extension.Call("CrafterSocketSend", socketId, text) is bool;

            public void Close(int socketId, int code, string reason) => _extension.Call("CrafterSocketClose", socketId, code, reason);

            public List<string> Drain() => _extension.Call("CrafterSocketDrain") as List<string> ?? None;
        }

#if CARBON
        /// <summary>Carbon: no sandbox, so the plugin owns the ClientWebSocket (same code as the Oxide extension).</summary>
        private sealed class DirectSocket : ISocket
        {
            private const int MaxInboundBytes = 256 * 1024;

            private readonly ConcurrentQueue<string> _events = new ConcurrentQueue<string>();
            private readonly ConcurrentDictionary<int, Connection> _connections = new ConcurrentDictionary<int, Connection>();
            private int _nextId;

            public int Open(string url, string token, string userAgent, int connectTimeoutMs)
            {
                var id = Interlocked.Increment(ref _nextId);
                var connection = new Connection(this, id);
                _connections[id] = connection;
                connection.Start(url, token, userAgent, connectTimeoutMs);
                return id;
            }

            public bool Send(int socketId, string text)
            {
                Connection connection;
                return _connections.TryGetValue(socketId, out connection) && connection.Enqueue(text);
            }

            public void Close(int socketId, int code, string reason)
            {
                Connection connection;
                if (_connections.TryGetValue(socketId, out connection)) connection.Close(code, reason);
            }

            public List<string> Drain()
            {
                var list = new List<string>();
                string item;
                while (list.Count < 500 && _events.TryDequeue(out item)) list.Add(item);
                return list;
            }

            private void Emit(string line) => _events.Enqueue(line);

            private void Remove(int id)
            {
                Connection removed;
                _connections.TryRemove(id, out removed);
            }

            private sealed class Connection
            {
                private readonly DirectSocket _pipe;
                private readonly int _id;
                private readonly ClientWebSocket _socket = new ClientWebSocket();
                private readonly CancellationTokenSource _cts = new CancellationTokenSource();
                private readonly ConcurrentQueue<string> _outbox = new ConcurrentQueue<string>();
                private readonly SemaphoreSlim _signal = new SemaphoreSlim(0);
                private int _closeCode = 1000;
                private string _closeReason = "";
                private int _ended;

                public Connection(DirectSocket pipe, int id)
                {
                    _pipe = pipe;
                    _id = id;
                }

                public void Start(string url, string token, string userAgent, int connectTimeoutMs)
                {
                    Task.Run(() => RunAsync(url, token, userAgent, connectTimeoutMs));
                }

                public bool Enqueue(string text)
                {
                    if (_ended != 0) return false;
                    _outbox.Enqueue(text);
                    _signal.Release();
                    return true;
                }

                public void Close(int code, string reason)
                {
                    if (_ended != 0) return;
                    _closeCode = code;
                    _closeReason = reason ?? "";
                    if (_socket.State != WebSocketState.Open)
                    {
                        try
                        {
                            _cts.Cancel();
                        }
                        catch (ObjectDisposedException)
                        {
                            // already gone
                        }
                        return;
                    }
                    _outbox.Enqueue(null);
                    _signal.Release();
                    Task.Delay(3000).ContinueWith(_ =>
                    {
                        if (_ended == 0) _socket.Abort();
                    });
                }

                private async Task RunAsync(string url, string token, string userAgent, int connectTimeoutMs)
                {
                    try
                    {
                        _socket.Options.SetRequestHeader("Authorization", "Bearer " + token);
                        try
                        {
                            _socket.Options.SetRequestHeader("User-Agent", userAgent);
                        }
                        catch (ArgumentException)
                        {
                            // restricted on some runtimes; informational only
                        }
                        using (var timeout = CancellationTokenSource.CreateLinkedTokenSource(_cts.Token))
                        {
                            timeout.CancelAfter(connectTimeoutMs);
                            try
                            {
                                await _socket.ConnectAsync(new Uri(url), timeout.Token).ConfigureAwait(false);
                            }
                            catch (Exception error)
                            {
                                End(-1, timeout.IsCancellationRequested ? "connect timeout" : "connect failed: " + error.GetType().Name);
                                return;
                            }
                        }
                        _pipe.Emit(_id + "|open");
                        var sender = Task.Run(() => SendLoopAsync());
                        await ReceiveLoopAsync().ConfigureAwait(false);
                        _cts.Cancel();
                        try
                        {
                            await sender.ConfigureAwait(false);
                        }
                        catch (Exception)
                        {
                            // ended with the socket
                        }
                    }
                    catch (Exception error)
                    {
                        End(-1, "connection lost: " + error.GetType().Name);
                    }
                    finally
                    {
                        End(-1, "connection lost");
                        _socket.Dispose();
                    }
                }

                private async Task ReceiveLoopAsync()
                {
                    var buffer = new byte[8192];
                    using (var message = new MemoryStream())
                    {
                        while (true)
                        {
                            WebSocketReceiveResult result;
                            try
                            {
                                result = await _socket.ReceiveAsync(new ArraySegment<byte>(buffer), _cts.Token).ConfigureAwait(false);
                            }
                            catch (Exception error)
                            {
                                End(-1, "connection lost: " + error.GetType().Name);
                                return;
                            }
                            if (result.MessageType == WebSocketMessageType.Close)
                            {
                                var code = _socket.CloseStatus.HasValue ? (int)_socket.CloseStatus.Value : -1;
                                var reason = _socket.CloseStatusDescription ?? "";
                                await CloseOutputAsync(WebSocketCloseStatus.NormalClosure, "").ConfigureAwait(false);
                                End(code, reason);
                                return;
                            }
                            message.Write(buffer, 0, result.Count);
                            if (message.Length > MaxInboundBytes)
                            {
                                await CloseOutputAsync(WebSocketCloseStatus.MessageTooBig, "message too big").ConfigureAwait(false);
                                End(1009, "inbound message above 256 KiB");
                                return;
                            }
                            if (!result.EndOfMessage) continue;
                            if (result.MessageType == WebSocketMessageType.Text)
                                _pipe.Emit(_id + "|message|" + Encoding.UTF8.GetString(message.GetBuffer(), 0, (int)message.Length));
                            message.SetLength(0);
                        }
                    }
                }

                private async Task SendLoopAsync()
                {
                    while (!_cts.IsCancellationRequested)
                    {
                        await _signal.WaitAsync(_cts.Token).ConfigureAwait(false);
                        string text;
                        while (_outbox.TryDequeue(out text))
                        {
                            if (text == null)
                            {
                                await CloseOutputAsync((WebSocketCloseStatus)_closeCode, _closeReason).ConfigureAwait(false);
                                continue;
                            }
                            if (_socket.State != WebSocketState.Open) continue;
                            var bytes = Encoding.UTF8.GetBytes(text);
                            await _socket.SendAsync(new ArraySegment<byte>(bytes), WebSocketMessageType.Text, true, _cts.Token).ConfigureAwait(false);
                        }
                    }
                }

                private async Task CloseOutputAsync(WebSocketCloseStatus status, string reason)
                {
                    if (_socket.State != WebSocketState.Open && _socket.State != WebSocketState.CloseReceived) return;
                    try
                    {
                        using (var cts = new CancellationTokenSource(2000))
                            await _socket.CloseOutputAsync(status, reason, cts.Token).ConfigureAwait(false);
                    }
                    catch (Exception)
                    {
                        _socket.Abort();
                    }
                }

                private void End(int code, string reason)
                {
                    if (Interlocked.Exchange(ref _ended, 1) != 0) return;
                    _pipe.Emit(_id + "|close|" + code + "|" + (reason ?? "").Replace('|', '/'));
                    _pipe.Remove(_id);
                    try
                    {
                        _cts.Cancel();
                    }
                    catch (ObjectDisposedException)
                    {
                        // already gone
                    }
                }
            }
        }
#endif

        #endregion
    }
}
