using System.Net.Sockets;
using MqttBroker.Server.Packets;

namespace MqttBroker.Server.Sessions;

public class MqttClientSession
{
    public string ClientId { get; set; } = string.Empty;
    public TcpClient? Client { get; set; }
    public NetworkStream? Stream { get; set; }
    public bool IsConnected { get; set; }
    public bool CleanSession { get; set; }
    public DateTime LastActivity { get; set; } = DateTime.UtcNow;
    public ushort KeepAlive { get; set; }
    
    // Subscriptions for this client
    public HashSet<string> Subscriptions { get; } = new();

    public async Task SendPacketAsync(byte[] data, CancellationToken cancellationToken = default)
    {
        if (Stream != null && IsConnected)
        {
            await Stream.WriteAsync(data, cancellationToken);
            await Stream.FlushAsync(cancellationToken);
        }
    }

    public void Disconnect()
    {
        IsConnected = false;
        Client?.Close();
        Stream?.Dispose();
    }
}
