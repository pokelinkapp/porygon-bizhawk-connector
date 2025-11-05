using System;
using System.Diagnostics;
using System.Net;
using BizHawk.Client.Common;
using BizHawk.Common;
using BizHawk.Emulation.Common;
using Google.Protobuf;
using Pokelink.Porygon.Proto;

namespace Pokelink.Porygon.BizhawkConnector;

[ExternalTool("Porygon")]
[ExternalToolApplicability.AnyRomLoaded]
public class PorygonTool : IExternalToolForm {
    public ApiContainer? MaybeApiContainer { get; set; }

    private IPAddress _serverAddress = IPAddress.Loopback;
    private ushort _serverPort = 3001;
    private bool _serverStarted = false;

    private Stopwatch _timer = new();

    private void StartServer() {
        if (MaybeApiContainer is not { } api) {
            Log.LogAction("ApiContainer is null");
            return;
        }
        _serverStarted = true;

        if (api.UserData.ContainsKey("porygon-server-port")) {
            var p = api.UserData.Get("porygon-server-port")!;
            
            if (ushort.TryParse(p.ToString(), out var port)) {
                _serverPort = port;
            }
        }

        if (api.UserData.ContainsKey("porygon-server-ip")) {
            var p = api.UserData.Get("porygon-server-ip")!;
            
            if (IPAddress.TryParse(p.ToString(), out var ip)) {
                _serverAddress = ip;
            }
        }

        BizhawkServer.SetDetails(_serverAddress, _serverPort);
        
        BizhawkServer.Start();
        _timer.Start();
    }

    public void UpdateValues(ToolFormUpdateType type) {
        if (MaybeApiContainer is not { } api) {
            Log.LogAction("ApiContainer is null");
            return;
        }

        if (type == ToolFormUpdateType.PostFrame) {
            // check if timer has elapsed 5 minutes
            if (_timer.ElapsedMilliseconds >= 300000) {
                api.EmuClient.SaveRam();
                _timer.Restart();
            }
        }

        if (api.Emulation.GetSystemId() == VSystemID.Raw.NULL) {
            return;
        }

        if (!_serverStarted) {
            StartServer();
        }
        
        try {
            if (BizhawkServer.Requests.Count != 0) {
                if (BizhawkServer.Requests.TryPeek(out var req)) {
                    switch (type) {
                        case ToolFormUpdateType.General:
                            break;
                        case ToolFormUpdateType.PreFrame:
                            if (req.Type == MemoryRequestType.Read) {
                                if (BizhawkServer.Requests.TryDequeue(out var requests)) {
                                    if (requests.Type == MemoryRequestType.Read) {
                                        var responseGroup = new MemoryResponseGroup {
                                            Id = requests.Id
                                        };

                                        foreach (var request in requests.Requests) {
                                            var response = new MemoryResponse();
                                            try {
                                                response.Data = ByteString.CopyFrom(api.Memory
                                                    .ReadByteRange(request.Address, (int)request.Length, VersionInfo.VersionStrToInt(VersionInfo.MainVersion) >= 0x020A0000 && api.Emulation.GetSystemId() == VSystemID.Raw.N3DS ? "System Bus" : null).ToArray());
                                                response.Success = true;
                                            } catch {
                                                response.Success = false;
                                            }

                                            responseGroup.Responses.Add(response);
                                        }

                                        BizhawkServer.DataHolder.TryAdd(requests.Id, responseGroup);
                                    }
                                }
                            }
                            break;
                        case ToolFormUpdateType.FastPreFrame:
                            break;
                        case ToolFormUpdateType.PostFrame:
                            break;
                        case ToolFormUpdateType.FastPostFrame:
                            break;
                        default:
                            throw new ArgumentOutOfRangeException(nameof(type), type, null);
                    }
                }
            }
        } catch (Exception ex) {
            // ignore
            Log.LogAction(ex.ToString());
        }
    }

    public void Restart() {
        _timer.Restart();
    }

    public bool AskSaveChanges() {
        return true;
    }

    public bool IsActive => true;
    public bool IsLoaded => true;

    public bool Focus() {
        return false;
    }

    public bool ContainsFocus => false;

    public void Show() {
    }

    public void Close() {
    }
}
