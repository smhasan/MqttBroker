using Microsoft.Extensions.Logging;
using MqttBroker.Server;

var loggerFactory = LoggerFactory.Create(builder =>
{
    builder.AddConsole();
    builder.SetMinimumLevel(LogLevel.Information);
});

var logger = loggerFactory.CreateLogger<MqttBrokerEngine>();
var broker = new MqttBrokerEngine(1883, logger);

Console.WriteLine("Starting MQTT Broker on port 1883...");
var cts = new CancellationTokenSource();

Console.CancelKeyPress += (s, e) =>
{
    e.Cancel = true;
    cts.Cancel();
};

await broker.StartAsync(cts.Token);
