using System.Net;
using System.Net.Sockets;
using System.Text;
using MqttBroker.Server.Sessions;
using MqttBroker.Server.Subscriptions;
using MqttBroker.Server.Packets;
using MqttBroker.Server.Protocol;
using Microsoft.Extensions.Logging;
using MqttBroker.Server.Collections;
using System.Collections.Concurrent;

namespace MqttBroker.Server;

public class MqttBrokerEngine
{
    private readonly int _port;
    private readonly TopicRegistry _topicRegistry = new();
    private readonly ConcurrentDictionary<string, MqttClientSession> _sessions = new();
    private readonly ILogger<MqttBrokerEngine> _logger;
    private TcpListener? _listener;
    private bool _isRunning;

    public MqttBrokerEngine(int port, ILogger<MqttBrokerEngine> logger)
    {
        _port = port;
        _logger = logger;
    }

    public async Task StartAsync(CancellationToken cancellationToken = default)
    {
        _listener = new TcpListener(IPAddress.Any, _port);
        _listener.Start();
        _isRunning = true;
        _logger.LogInformation("MQTT Broker started on port {Port}", _port);

        // Background task for keep-alive monitoring
        _ = RunKeepAliveMonitorAsync(cancellationToken);

        while (!cancellationToken.IsCancellationRequested && _isRunning)
        {
            try
            {
                var client = await _listener.AcceptTcpClientAsync(cancellationToken);
                _logger.LogInformation("New client connecting...");
                _ = HandleClientAsync(client, cancellationToken);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                _logger.LogError(ex, "Error accepting client connection");
            }
        }
    }

    private async Task HandleClientAsync(TcpClient client, CancellationToken ct)
    {
        using var stream = client.GetStream();
        var session = new MqttClientSession { Client = client, Stream = stream, IsConnected = true };
        
        try
        {
            while (client.Connected && !ct.IsCancellationRequested)
            {
                // Basic packet reading logic
                // 1. Read Fixed Header (first byte)
                byte[] header = new byte[1];
                int read = await stream.ReadAsync(header.AsMemory(0, 1), ct);
                if (read == 0) break;

                byte firstByte = header[0];
                var packetType = (MqttPacketType)(firstByte >> 4);
                
                // 2. Read Remaining Length (Variable Byte Integer)
                int remainingLength = await ReadRemainingLengthAsync(stream, ct);
                
                // 3. Read Remaining Data
                byte[] data = new byte[remainingLength];
                if (remainingLength > 0)
                {
                    await ReadExactlyAsync(stream, data, remainingLength, ct);
                }

                await ProcessPacketAsync(session, packetType, data, ct);
                session.LastActivity = DateTime.UtcNow;
            }
        }
        catch (Exception ex)
        {
            _logger.LogWarning("Client {ClientId} disconnected with error: {Message}", session.ClientId, ex.Message);
        }
        finally
        {
            CleanupSession(session);
        }
    }

    private async Task ProcessPacketAsync(MqttClientSession session, MqttPacketType type, byte[] data, CancellationToken ct)
    {
        switch (type)
        {
            case MqttPacketType.CONNECT:
                await HandleConnectAsync(session, data, ct);
                break;
            case MqttPacketType.PUBLISH:
                await HandlePublishAsync(session, data, ct);
                break;
            case MqttPacketType.SUBSCRIBE:
                await HandleSubscribeAsync(session, data, ct);
                break;
            case MqttPacketType.PINGREQ:
                await HandlePingReqAsync(session, ct);
                break;
            case MqttPacketType.DISCONNECT:
                _logger.LogInformation("Client {ClientId} disconnecting gracefully.", session.ClientId);
                session.Disconnect();
                break;
            default:
                _logger.LogWarning("Unsupported packet type: {Type}", type);
                break;
        }
    }

    // Packet Handlers Placeholder
    private async Task HandleConnectAsync(MqttClientSession session, byte[] data, CancellationToken ct)
    {
        int offset = 0;
        // Skip Protocol Name (e.g., "MQTT")
        string protocolName = MqttProtocolReader.ReadString(data, ref offset);
        byte protocolLevel = data[offset++];
        byte connectFlags = data[offset++];
        ushort keepAlive = MqttProtocolReader.ReadUInt16(data, ref offset);
        
        string clientId = MqttProtocolReader.ReadString(data, ref offset);
        if (string.IsNullOrEmpty(clientId)) clientId = $"Anon-{Guid.NewGuid():N}";

        session.ClientId = clientId;
        session.KeepAlive = keepAlive;
        session.CleanSession = (connectFlags & 0x02) != 0;
        
        _sessions[session.ClientId] = session;
        _logger.LogInformation("Client {ClientId} (Clean={Clean}) connected with KeepAlive {KeepAlive}s", 
            session.ClientId, session.CleanSession, session.KeepAlive);

        // Send CONNACK
        byte[] connack = { 0x20, 0x02, 0x00, 0x00 }; 
        await session.SendPacketAsync(connack, ct);
    }

    private async Task HandlePingReqAsync(MqttClientSession session, CancellationToken ct)
    {
        byte[] pingresp = { 0xD0, 0x00 }; 
        await session.SendPacketAsync(pingresp, ct);
    }

    private async Task HandleSubscribeAsync(MqttClientSession session, byte[] data, CancellationToken ct)
    {
        int offset = 0;
        ushort packetId = MqttProtocolReader.ReadUInt16(data, ref offset);
        
        // MQTT can have multiple topics in one SUBSCRIBE, but we'll parse at least one
        while (offset < data.Length)
        {
            string topicFilter = MqttProtocolReader.ReadString(data, ref offset);
            if (string.IsNullOrEmpty(topicFilter)) break;
            
            byte qos = data[offset++]; // Requested QoS
            
            _topicRegistry.Subscribe(session.ClientId, topicFilter);
            session.Subscriptions.Add(topicFilter);
            _logger.LogInformation("Client {ClientId} subscribed to {Topic} (QoS {QoS})", session.ClientId, topicFilter, qos);
        }

        // Send SUBACK
        byte[] suback = { 0x90, 0x03, (byte)(packetId >> 8), (byte)(packetId & 0xFF), 0x00 };
        await session.SendPacketAsync(suback, ct);
    }

    private async Task HandlePublishAsync(MqttClientSession session, byte[] data, CancellationToken ct)
    {
        int offset = 0;
        string topic = MqttProtocolReader.ReadString(data, ref offset);
        
        // Remaining data is payload
        byte[] payload = data[offset..];
        string payloadStr = Encoding.UTF8.GetString(payload);

        _logger.LogInformation("Message from {ClientId} on {Topic}: {Payload}", session.ClientId, topic, payloadStr);

        // Route to subscribers
        var subscribers = _topicRegistry.GetSubscribers(topic);
        foreach (var subId in subscribers)
        {
            if (_sessions.TryGetValue(subId, out var subSession) && subSession.IsConnected)
            {
                // In a real broker, we'd construct a proper PUBLISH packet.
                // For this design demo, we'll log the routing.
                _logger.LogDebug("Routing message to {Subscriber}", subId);
                
                // Construct a simple PUBLISH packet to forward (simplified)
                var forwardData = ConstructPublishPacket(topic, payload);
                await subSession.SendPacketAsync(forwardData, ct);
            }
        }
    }

    private byte[] ConstructPublishPacket(string topic, byte[] payload)
    {
        var topicBytes = Encoding.UTF8.GetBytes(topic);
        int totalLen = 2 + topicBytes.Length + payload.Length;
        
        var packet = new List<byte> { 0x30 }; // Fixed Header
        packet.AddRange(EncodeRemainingLength(totalLen));
        packet.Add((byte)(topicBytes.Length >> 8));
        packet.Add((byte)(topicBytes.Length & 0xFF));
        packet.AddRange(topicBytes);
        packet.AddRange(payload);
        
        return packet.ToArray();
    }

    private byte[] EncodeRemainingLength(int length)
    {
        var res = new List<byte>();
        do
        {
            byte d = (byte)(length % 128);
            length /= 128;
            if (length > 0) d |= 0x80;
            res.Add(d);
        } while (length > 0);
        return res.ToArray();
    }

    private async Task RunKeepAliveMonitorAsync(CancellationToken ct)
    {
        while (!ct.IsCancellationRequested)
        {
            var now = DateTime.UtcNow;
            foreach (var session in _sessions.Values)
            {
                if (session.IsConnected && (now - session.LastActivity).TotalSeconds > 90) // 1.5x keepalive fallback
                {
                    _logger.LogWarning("Client {ClientId} timed out. Disconnecting.", session.ClientId);
                    session.Disconnect();
                }
            }
            await Task.Delay(5000, ct);
        }
    }

    private void CleanupSession(MqttClientSession session)
    {
        session.Disconnect();
        if (!session.CleanSession && !string.IsNullOrEmpty(session.ClientId))
        {
            // Keep session state if not clean session (persistent session)
        }
        else if (!string.IsNullOrEmpty(session.ClientId))
        {
            _sessions.TryRemove(session.ClientId, out _);
            // Also remove from topic registry
            foreach (var topic in session.Subscriptions)
            {
                _topicRegistry.Unsubscribe(session.ClientId, topic);
            }
        }
    }

    // MQTT protocol helpers
    private async Task<int> ReadRemainingLengthAsync(NetworkStream stream, CancellationToken ct)
    {
        int multiplier = 1;
        int value = 0;
        byte encodedByte;
        do
        {
            byte[] buf = new byte[1];
            await ReadExactlyAsync(stream, buf, 1, ct);
            encodedByte = buf[0];
            value += (encodedByte & 127) * multiplier;
            multiplier *= 128;
            if (multiplier > 128 * 128 * 128) throw new Exception("Malformed Remaining Length");
        } while ((encodedByte & 128) != 0);
        return value;
    }

    private async Task ReadExactlyAsync(NetworkStream stream, byte[] buffer, int count, CancellationToken ct)
    {
        int totalRead = 0;
        while (totalRead < count)
        {
            int read = await stream.ReadAsync(buffer.AsMemory(totalRead, count - totalRead), ct);
            if (read == 0) throw new Exception("Connection closed while reading data");
            totalRead += read;
        }
    }
}
