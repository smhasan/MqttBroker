using System.Collections.Concurrent;

namespace MqttBroker.Server.Collections;

public class ConcurrentHashSet<T> where T : notnull
{
    private readonly ConcurrentDictionary<T, byte> _dictionary = new();
    public void Add(T item) => _dictionary.TryAdd(item, 0);
    public bool Remove(T item) => _dictionary.TryRemove(item, out _);
    public IEnumerable<T> Items => _dictionary.Keys;
}
