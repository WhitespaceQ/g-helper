using System;
using System.IO;
using System.IO.Pipes;
using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization;

public sealed class AsusFanControlClient : IDisposable
{
    private const string PipeName = "AsusFanControl";
    private const int ConnectTimeoutMs = 200;
    private const int MaxFrameBytes = 65536; // 64 * 1024 bytes including delimiter

    private static readonly UTF8Encoding StrictUtf8 =
        new UTF8Encoding(encoderShouldEmitUTF8Identifier: false, throwOnInvalidBytes: true);

    private readonly object _syncLock = new object();
    private readonly byte[] _readBuffer = new byte[MaxFrameBytes];
    private NamedPipeClientStream? _pipe;

    /// <summary>
    /// Translates G-Helper ACPI fan endpoint IDs into AsusFanControl NDJSON requests
    /// and returns RPM, or -1 on error.
    /// </summary>
    public int DeviceGet(uint deviceId)
    {
        byte? fanIndex = deviceId switch
        {
            AsusACPI.CPU_Fan => 0,
            AsusACPI.GPU_Fan => 1,
            AsusACPI.Mid_Fan => 2,
            _ => null
        };

        if (fanIndex is null)
        {
            return -1;
        }

        return GetFanSpeedRpm(fanIndex.Value);
    }

    private int GetFanSpeedRpm(byte fanIndex)
    {
        var request = new GetFanSpeedRequest { FanIndex = fanIndex };

        lock (_syncLock)
        {
            // Try on the existing pipe handle, and retry once if the stream disconnected
            for (int attempt = 0; attempt < 2; attempt++)
            {
                try
                {
                    EnsureConnected();
                    SendFrame(_pipe!, request);
                    return ReadFanSpeedResponse(_pipe!, fanIndex);
                }
                catch (IOException)
                {
                    ClosePipe();
                }
                catch (Exception ex) when (ex is TimeoutException || ex is InvalidDataException || ex is JsonException)
                {
                    Logger.WriteLine($"AsusFanControl protocol/connection error: {ex.Message}");
                    ClosePipe();
                    return -1;
                }
            }

            return -1;
        }
    }

    private void EnsureConnected()
    {
        if (_pipe is { IsConnected: true })
        {
            return;
        }

        ClosePipe();

        var client = new NamedPipeClientStream(
            serverName: ".",
            pipeName: PipeName,
            direction: PipeDirection.InOut,
            options: PipeOptions.None);

        try
        {
            client.Connect(ConnectTimeoutMs);
            _pipe = client;
        }
        catch
        {
            client.Dispose();
            throw;
        }
    }

    private static void SendFrame<T>(Stream stream, T payload)
    {
        // Compact serialization emits no unescaped newline characters
        string json = JsonSerializer.Serialize(payload);
        int maxByteCount = StrictUtf8.GetMaxByteCount(json.Length) + 1;
        byte[] wireBytes = new byte[maxByteCount];

        int written = StrictUtf8.GetBytes(json, 0, json.Length, wireBytes, 0);
        wireBytes[written++] = 0x0A; // Line Feed (\n)

        if (written > MaxFrameBytes)
        {
            throw new InvalidDataException($"MessageTooLarge: outbound frame ({written} bytes) exceeds {MaxFrameBytes} bytes.");
        }

        stream.Write(wireBytes, 0, written);
        stream.Flush();
    }

    private int ReadFanSpeedResponse(Stream stream, byte expectedFanIndex)
    {
        int count = 0;

        while (true)
        {
            int b = stream.ReadByte();
            if (b == -1)
            {
                if (count == 0)
                {
                    throw new EndOfStreamException("Clean EOF: pipe closed at frame boundary.");
                }

                throw new IOException("UnexpectedEof: pipe closed mid-frame before newline delimiter.");
            }

            if (count >= MaxFrameBytes)
            {
                throw new InvalidDataException($"MessageTooLarge: inbound frame exceeded {MaxFrameBytes} bytes.");
            }

            _readBuffer[count++] = (byte)b;

            if (b == 0x0A) // '\n'
            {
                break;
            }
        }

        // Strip terminating LF (0x0A)
        count--;

        // Strip optional preceding CR (0x0D)
        if (count > 0 && _readBuffer[count - 1] == 0x0D)
        {
            count--;
        }

        if (count == 0)
        {
            throw new JsonException("Empty frame received (bare newline).");
        }

        string responseJson = StrictUtf8.GetString(_readBuffer, 0, count);

        using JsonDocument doc = JsonDocument.Parse(responseJson);
        JsonElement root = doc.RootElement;

        if (root.ValueKind != JsonValueKind.Object ||
            !root.TryGetProperty("type", out JsonElement typeProp) ||
            typeProp.ValueKind != JsonValueKind.String)
        {
            throw new JsonException("Malformed response envelope: missing string 'type' field.");
        }

        string? messageType = typeProp.GetString();

        if (messageType == "fan_speed")
        {
            if (!root.TryGetProperty("rpm", out JsonElement rpmProp) || !rpmProp.TryGetInt32(out int rpm))
            {
                throw new JsonException("Malformed 'fan_speed' response: missing or invalid 'rpm'.");
            }

            if (root.TryGetProperty("fan_index", out JsonElement idxProp) &&
                idxProp.TryGetByte(out byte returnedIndex) &&
                returnedIndex != expectedFanIndex)
            {
                throw new JsonException($"Mismatched fan_index: expected {expectedFanIndex}, received {returnedIndex}.");
            }

            return rpm;
        }

        if (messageType == "error")
        {
            string code = root.TryGetProperty("code", out JsonElement codeProp) ? codeProp.GetString() ?? "unknown" : "unknown";
            string msg = root.TryGetProperty("message", out JsonElement msgProp) ? msgProp.GetString() ?? string.Empty : string.Empty;
            Logger.WriteLine($"AsusFanControl error ({code}): {msg}");
            return -1;
        }

        throw new JsonException($"Unexpected response type '{messageType}' for get_fan_speed.");
    }

    private void ClosePipe()
    {
        if (_pipe is not null)
        {
            try
            {
                _pipe.Dispose();
            }
            catch
            {
                // Ignore disposal errors on broken pipe handles
            }
            finally
            {
                _pipe = null;
            }
        }
    }

    public void Dispose()
    {
        lock (_syncLock)
        {
            ClosePipe();
        }
    }

    private sealed class GetFanSpeedRequest
    {
        [JsonPropertyName("type")]
        public string Type { get; } = "get_fan_speed";

        [JsonPropertyName("fan_index")]
        public byte FanIndex { get; init; }
    }
}
