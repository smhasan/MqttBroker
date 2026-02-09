using MqttBroker.Server.Collections;
using System.Collections.Concurrent;
using System.Text.RegularExpressions;

namespace MqttBroker.Server.Subscriptions;

public class TopicRegistry
{
    private readonly ConcurrentDictionary<string, ConcurrentHashSet<string>> _subscriptions = new();

    public void Subscribe(string clientId, string topicFilter)
    {
        var subscribers = _subscriptions.GetOrAdd(topicFilter, _ => new ConcurrentHashSet<string>());
        subscribers.Add(clientId);
    }

    public void Unsubscribe(string clientId, string topicFilter)
    {
        if (_subscriptions.TryGetValue(topicFilter, out var subscribers))
        {
            subscribers.Remove(clientId);
        }
    }

    public IEnumerable<string> GetSubscribers(string topic)
    {
        var result = new HashSet<string>();
        
        foreach (var filter in _subscriptions.Keys)
        {
            if (IsMatch(topic, filter))
            {
                if (_subscriptions.TryGetValue(filter, out var subscribers))
                {
                    foreach (var id in subscribers.Items)
                    {
                        result.Add(id);
                    }
                }
            }
        }
        
        return result;
    }

    private bool IsMatch(string topic, string filter)
    {
        if (topic == filter) return true;
        if (filter == "#") return true;

        // Convert MQTT wildcard to Regex
        // + matches one level
        // # matches zero or more levels at the end
        var pattern = "^" + Regex.Escape(filter)
            .Replace("\\+", "[^/]+")
            .Replace("\\#", ".*") + "$";

        return Regex.IsMatch(topic, pattern);
    }
}
