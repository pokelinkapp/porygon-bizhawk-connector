using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Net;
using System.Net.Sockets;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Google.Protobuf;
using Pokelink.Porygon.Proto;

namespace Pokelink.Porygon.BizhawkConnector;

public class BizhawkServer {
    private static IPEndPoint? _endPoint;
    private static TcpListener? _listener;
    private static CancellationTokenSource? _cancellationTokenSource;
    private static Task? _listenerLoop = null;
    private static Task? _serverLoop = null;
    private static readonly List<TcpClient> Connections = [];

    internal static readonly List<Task> Tasks = [];
    internal static readonly ConcurrentDictionary<uint, MemoryResponseGroup> DataHolder = new();
    internal static readonly ConcurrentQueue<MemoryRequestGroup> Requests = new();


    internal static void SetDetails(IPAddress ip, ushort port) {
        _endPoint = new IPEndPoint(ip, port);
    }

    internal static void Stop() {
        if (_listener == null) {
            return;
        }

        _serverLoop = null;

        _listenerLoop = null;

        while (Requests.Count != 0) {
            Requests.TryDequeue(out _);
        }
        
        DataHolder.Clear();
    }

    internal static void Start() {
        if (_endPoint == null) {
            return;
        }

        if (_serverLoop != null) {
            return;
        }
        
        Connections.Clear();
        Tasks.Clear();
        DataHolder.Clear();
        while (Requests.Any()) {
            Requests.TryDequeue(out _);
        }

        _cancellationTokenSource = new CancellationTokenSource();
        _listener = new TcpListener(_endPoint);
        _serverLoop = Task.Factory.StartNew(async () => await Loop(_cancellationTokenSource.Token), _cancellationTokenSource.Token, TaskCreationOptions.LongRunning, TaskScheduler.Default);
        _listenerLoop = Task.Factory.StartNew(async() => await Listen(_cancellationTokenSource.Token), _cancellationTokenSource.Token, TaskCreationOptions.LongRunning, TaskScheduler.Default);

        Console.WriteLine($"Porygon server is now waiting for connections: {_endPoint.Port}");
    }

    internal static async Task ProcessMessage(TcpClient sender, byte[] requestData, CancellationToken token) {
        MemoryRequestGroup request;
        try {
            request = MemoryRequestGroup.Parser.ParseFrom(requestData);
        } catch {
            Console.WriteLine("Failed to parse data");
            return;
        }
        

        Requests.Enqueue(request);
        
        var check = true;

        try {
            while (check && !token.IsCancellationRequested) {
                check = !DataHolder.ContainsKey(request.Id);
                await Task.Delay(1, token);
            }
        } catch (Exception ex) {
            Console.WriteLine(ex);
        }

        if (token.IsCancellationRequested) {
            sender.Close();
            return;
        }
        

        try {
            var toSend = DataHolder[request.Id].ToByteArray();
            var stream = sender.GetStream();
            
            if (toSend != null) {
                await stream.WriteAsync(toSend, 0, toSend.Length, token);
            } else {
                await stream.WriteAsync([], 0, 0, token);
            }

            await stream.FlushAsync(token);
        } catch (Exception ex) {
            Console.WriteLine(ex);
        }

        while (!DataHolder.TryRemove(request.Id, out _)) {
            await Task.Delay(1, token);
        }
    }

    private static async Task Loop(CancellationToken token) {
        var data = new MemoryStream();
        var buff = new byte[512];
        while (!token.IsCancellationRequested) {
            try {
                for (var i = 0; i < Connections.Count; i++) {
                    data.SetLength(0);
                    var sender = Connections[i];
                    if (!sender.Connected) {
                        Connections.RemoveAt(i);
                        Console.WriteLine("Connection closed");
                        i--;
                        continue;
                    }

                    if (sender.Available == 0) {
                        continue;
                    }

                    NetworkStream? stream;

                    try {
                        stream = sender.GetStream();
                    } catch {
                        continue;
                    }

                    int read;
                    while ((read = await stream.ReadAsync(buff, 0, buff.Length, token)) != 0) {
                        data.Write(buff, 0, read);

                        if (sender.Available == 0) {
                            break;
                        }
                    }

                    try {
                        // Non Async due to dependency issue
                        Tasks.Add(ProcessMessage(sender, data.ToArray(), token));
                    } catch (Exception ex) {
                        Console.WriteLine(ex.ToString());
                        continue;
                    }

                    if (Tasks.Any(x => x.IsCompleted)) {
                        Tasks.RemoveAll(x => x.IsCompleted);
                    }

                    data.Seek(0, SeekOrigin.Begin);
                }
            } catch (Exception ex) {
                Console.WriteLine(ex.ToString());
                continue;
            }

            try {
                await Task.Delay(1, token);
            } catch {
                // ignore
            }
        }

        data.Dispose();
    }

    private static async Task Listen(CancellationToken token) {
        if (_listener == null) {
            return;
        }

        _listener.Start();

        while (!token.IsCancellationRequested) {
            TcpClient? sender = null;
            try {
                try {
                    sender = await _listener.AcceptTcpClientAsync();
                } catch {
                    _listener.Start();
                    continue;
                }
            } catch {
                // ignore
            }

            if (sender == null) {
                continue;
            }
            Console.WriteLine("New connection accepted");
            Connections.Add(sender);
        }

        foreach (var task in Tasks.Where(x => !x.IsCompleted)) {
            await task;
        }

        foreach (var client in Connections) {
            client.Close();
        }
        
        Connections.Clear();
        Stop();

        _listener.Stop();
        _listener = null;
    }
}
