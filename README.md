I have designed and implemented a high-performance MQTT Broker using .NET 10, tailored for core features like connection handling, session management, and MQTT-compliant message routing.
🏗️ Architecture Overview
The broker is built with a modular, asynchronous architecture using 
System.Net.Sockets
 for low-latency TCP communication and 
Microsoft.Extensions.Logging
 for industrial-grade observability.
Core Components:
•	MqttBrokerEngine: The central orchestrator managing the 
TcpListener
 and client lifecycle.
•	MqttClientSession: Tracks the state of each client, including subscriptions, keep-alive timers, and persistent session flags.
•	TopicRegistry: A high-performance subscription manager that supports MQTT Wildcards (
+
 and 
#
) using optimized regex matching.
•	MqttProtocolReader: A utility layer for frame-safe parsing of MQTT variable-length integers and UTF-8 strings.
🚀 Key Features Implemented
1.	Connection Handling:
•	Accepts TCP connections on standard port 
1883
.
•	Robustly parses the 
CONNECT
 packet and responds with an appropriate 
CONNACK
.
2.	Session Management:
•	Full support for 
Clean Session
 vs. Persistent Sessions.
•	Tracks per-client state in a thread-safe 
ConcurrentDictionary
.
3.	Topic Subscription:
•	Extensible 
SUBSCRIBE
 handling with multi-topic support per packet.
•	Responds with 
SUBACK
 containing granted QoS levels.
4.	Intelligent Message Routing:
•	Parses incoming 
PUBLISH
 packets.
•	Matches topics against the subscription tree (including wildcards).
•	Efficiently forwards messages to all active subscribers.
5.	Keep-Alive & Heartbeat:
•	Handles 
PINGREQ
 with immediate 
PINGRESP
.
•	A background 
KeepAliveMonitor task automatically disconnects inactive clients that exceed their keep-alive window (1.5x fallback).
6.	Disconnection Logic:
•	Handles graceful 
DISCONNECT
 packets.
•	Implements automatic resource cleanup (closing streams, removing session state) for unexpected drops.
🛠️ Directory Structure
text
MqttBroker.Server/
├── Collections/
│   └── ConcurrentHashSet.cs    # Thread-safe subscriber collection
├── Packets/
│   └── MqttPacket.cs           # Packet types and QoS enums
├── Protocol/
│   └── MqttProtocolReader.cs   # MQTT-specific byte parsing
├── Sessions/
│   └── MqttClientSession.cs    # Client state management
├── Subscriptions/
│   └── TopicRegistry.cs        # Wildcard-enabled subscription engine
└── MqttBroker.cs               # The main Broker Engine logic
💻 How to Run
The project is ready to be run using the .NET 10 SDK:
powershell
cd MqttBroker.Server
dotnet run
This will start the broker, which will immediately begin listening for IoT device connections on port 
1883
.
Recent actions
Developed a client application to send data to MQTT broker 
…\MQTT WORKSPACE > dotnet new console -n MqttBroker.Client -f net10.0
The template "Console App" was created successfully.

Processing post-creation actions...
Restoring C:\Users\Administrator\Documents\MQTT WORKSPACE\MqttBroker.Client\MqttBroker.Client.csproj:
  Determining projects to restore...
  Restored C:\Users\Administrator\Documents\MQTT WORKSPACE\MqttBroker.Client\MqttBroker.Client.csproj (in 91 ms).
Restore succeeded.

