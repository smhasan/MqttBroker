using System.Text;

namespace MqttBroker.Server.Protocol;

public static class MqttProtocolReader
{
    public static string ReadString(ReadOnlySpan<byte> data, ref int offset)
    {
        if (data.Length < offset + 2) return string.Empty;
        
        ushort length = (ushort)((data[offset] << 8) | data[offset + 1]);
        offset += 2;
        
        if (data.Length < offset + length) return string.Empty;
        
        string result = Encoding.UTF8.GetString(data.Slice(offset, length));
        offset += length;
        
        return result;
    }

    public static ushort ReadUInt16(ReadOnlySpan<byte> data, ref int offset)
    {
        if (data.Length < offset + 2) return 0;
        ushort result = (ushort)((data[offset] << 8) | data[offset + 1]);
        offset += 2;
        return result;
    }
}
