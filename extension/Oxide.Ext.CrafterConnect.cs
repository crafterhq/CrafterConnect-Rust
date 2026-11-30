using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.IO;
using System.Net.WebSockets;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Oxide.Core;
using Oxide.Core.Extensions;
using Oxide.Core.Plugins;

// Oxide extension that gives the CrafterConnector plugin a WebSocket (protocol 3, #673). Oxide plugins run in a
// sandbox without System.Net / System.Threading, so the socket lives here and the plugin talks to it through hook
// calls on the core plugin "CrafterConnectSocket":
//
//   int          CrafterSocketOpen(string url, string token, string userAgent, int connectTimeoutMs)
//   bool         CrafterSocketSend(int socketId, string text)
//   void         CrafterSocketClose(int socketId, int closeCode, string reason)
//   List<string> CrafterSocketDrain()   events since the last call, oldest first:
//                "<id>|open", "<id>|message|<text>", "<id>|close|<code or -1>|<reason>"
//
// The extension knows nothing about the protocol: it is a pipe. The plugin drains it on the main thread, so no Oxide
// API is called from a socket thread. The token is only put in the Authorization header and never logged.
namespace Oxide.Ext.CrafterConnect
{
    public sealed class CrafterConnectExtension : Extension
    {
        public const int Major = 1, Minor = 0, Patch = 0;

        public CrafterConnectExtension(ExtensionManager manager) : base(manager)
        {
        }

        public override string Name => "CrafterConnect";

        public override string Author => "Crafter";

        public override VersionNumber Version => new VersionNumber(Major, Minor, Patch);

        public override void Load()
        {
            Manager.RegisterPluginLoader(new CrafterConnectPluginLoader());
        }

        public override void OnShutdown()
        {
            SocketPipe.Shared.CloseAll();
        }
    }

    public sealed class CrafterConnectPluginLoader : PluginLoader
    {
        public override Type[] CorePlugins => new[] { typeof(CrafterConnectSocket) };
    }

    /// <summary>Core plugin the CrafterConnector plugin finds with plugins.Find("CrafterConnectSocket").</summary>
    public sealed class CrafterConnectSocket : CSPlugin
    {
        public CrafterConnectSocket()
        {
            Name = "CrafterConnectSocket";
            Title = "Crafter Connect Socket";
            Author = "Crafter";
            Version = new VersionNumber(CrafterConnectExtension.Major, CrafterConnectExtension.Minor, CrafterConnectExtension.Patch);
        }

        [HookMethod("CrafterSocketOpen")]
        public int CrafterSocketOpen(string url, string token, string userAgent, int connectTimeoutMs) =>
            SocketPipe.Shared.Open(url, token, userAgent, connectTimeoutMs);

        [HookMethod("CrafterSocketSend")]
        public bool CrafterSocketSend(int socketId, string text) => SocketPipe.Shared.Send(socketId, text);

        [HookMethod("CrafterSocketClose")]
        public void CrafterSocketClose(int socketId, int closeCode, string reason) =>
            SocketPipe.Shared.Close(socketId, closeCode, reason);

        [HookMethod("CrafterSocketDrain")]
        public List<string> CrafterSocketDrain() => SocketPipe.Shared.Drain();
    }

    /// <summary>ClientWebSocket connections with a thread-safe event queue (same code as the Carbon path of the plugin).</summary>
    public sealed class SocketPipe
    {
        public static readonly SocketPipe Shared = new SocketPipe();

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

        public bool Send(int id, string text)
        {
            Connection connection;
            return _connections.TryGetValue(id, out connection) && connection.Enqueue(text);
        }

        public void Close(int id, int code, string reason)
        {
            Connection connection;
            if (_connections.TryGetValue(id, out connection)) connection.Close(code, reason);
        }

        public List<string> Drain()
        {
            var list = new List<string>();
            string item;
            while (list.Count < 500 && _events.TryDequeue(out item)) list.Add(item);
            return list;
        }

        public void CloseAll()
        {
            foreach (var connection in _connections.Values) connection.Close(1000, "shutdown");
        }

        private void Emit(string line) => _events.Enqueue(line);

        private void Remove(int id)
        {
            Connection removed;
            _connections.TryRemove(id, out removed);
        }

        private sealed class Connection
        {
            private readonly SocketPipe _pipe;
            private readonly int _id;
            private readonly ClientWebSocket _socket = new ClientWebSocket();
            private readonly CancellationTokenSource _cts = new CancellationTokenSource();
            private readonly ConcurrentQueue<string> _outbox = new ConcurrentQueue<string>();
            private readonly SemaphoreSlim _signal = new SemaphoreSlim(0);
            private int _closeCode = -1;
            private string _closeReason;
            private int _ended;

            public Connection(SocketPipe pipe, int id)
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
                    // Still connecting: give up on it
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
                _outbox.Enqueue(null); // close marker after the pending sends
                _signal.Release();
                // A dead peer never answers the close: abort after 3 s so the receive loop ends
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
                var message = new MemoryStream();
                try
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
                            try
                            {
                                using (var cts = new CancellationTokenSource(2000))
                                    await _socket.CloseOutputAsync(WebSocketCloseStatus.NormalClosure, "", cts.Token).ConfigureAwait(false);
                            }
                            catch (Exception)
                            {
                                // already gone
                            }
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
                finally
                {
                    message.Dispose();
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
                            // Close requested by the plugin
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

            /// <summary>Reports the end once; later calls are ignored.</summary>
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
}
