# Event-Driven Architecture with RabbitMQ & .NET

A practical implementation of an Event-Driven system using **RabbitMQ** and **.NET 8/9**. This project demonstrates core distributed system patterns including Pub/Sub, Durable Queues, Topic Routing, Dead Letter Exchanges (DLX), and Horizontal Scaling (Competing Consumers).

## 🏗 Architecture Overview

This solution simulates an E-Commerce Order Processing system where the "Order API" acts as a producer, and multiple background workers process the orders independently.

```text
[ Order API ] --(Publish)--> [ Topic Exchange: order_exchange ]
                                     |
                                     +---(Routing: #)----------------> [ Inventory Queue ]
                                     |                                       |
                                     |                                   [ Inventory Worker A ]
                                     |                                   [ Inventory Worker B ] (Scaling)
                                     |
                                     +---(Routing: *.urgent)---------> [ Notification Queue ]
                                     |                                       |
                                     |                                   [ Notification Worker ]
                                     |
                                     +---(Rejection/Nack)------------> [ Dead Letter Exchange ]
                                                                             |
```
## The Microservices
OrderQueueApp (Producer): A Minimal API that accepts HTTP POST requests and publishes events. Randomly flags orders as "Urgent" or "Normal".

InventoryWorker (Consumer): A Background Service that processes ALL orders (# wildcard). Implements a Dead Letter Exchange safety net for poison messages.

NotificationWorker (Consumer): A Background Service that processes ONLY "Urgent" orders (*.urgent).

Contracts: Shared Class Library containing the message definitions (POCOs).

## 🚀 Key Concepts Implemented
1. Topic Exchange Routing
Moved from Fanout to Topic Exchange.

Producer: Tags messages with routing keys: order.created.urgent or order.created.normal.

Inventory: Subscribes to order.created.# (Receives everything).

Notification: Subscribes to order.created.urgent (Filters for specific traffic).

2. Resilience & Persistence
Durable Queues: Queues are saved to disk (durable: true). If the consumers crash, messages are preserved.

Manual Acknowledgement: autoAck: false. Messages are only removed from the queue after successful processing. If a worker crashes mid-process, the message is re-delivered to another worker.

3. The "Poison Message" Handling (DLX)
Implemented a Dead Letter Exchange (DLX) for InventoryWorker.

If a message is malformed (e.g., Quantity < 0), the worker Rejects (Nack) it with requeue: false.

RabbitMQ automatically moves it to the inventory_dead_letter_queue instead of looping infinitely.

4. Horizontal Scaling (Competing Consumers)
Demonstrated by running multiple instances of InventoryWorker.

RabbitMQ distributes load via Round Robin.

Allows increasing throughput without changing the Producer code.

## 🛠️ Prerequisites & Setup
1. RabbitMQ (Local Windows Install)
Install Erlang: Download Here (Required runtime).

Install RabbitMQ: Download Here.

Enable Management UI: Run this in Administrator CMD:

DOS

cd "C:\Program Files\RabbitMQ Server\rabbitmq_server-x.x.x\sbin"
rabbitmq-plugins enable rabbitmq_management
net stop RabbitMQ && net start RabbitMQ
Access Dashboard: http://localhost:15672 (User: guest, Pass: guest).

2. Project Setup
PowerShell

# Restore dependencies
dotnet restore

# Run the solution (Starts API and both Workers)
# Right-click Solution -> Set Startup Projects -> Multiple -> Start All
🧪 How to Test Scenarios
Scenario A: Happy Path & Routing
Send a generic request via PowerShell or .http file.

Action: POST to /orders

# Result:

API returns 200 OK.

InventoryWorker logs the message.

NotificationWorker logs the message ONLY IF it was routed as "Urgent" (Random logic in API).

Scenario B: The Poison Message (DLX Test)
Send an order with negative quantity to trigger the validation error.

PowerShell

Invoke-RestMethod -Method Post -Uri "http://localhost:5000/orders" -ContentType "application/json" -Body '{ "productName": "Bad Item", "quantity": -1 }'
Observation:

Worker logs "Poison message detected".

Message is Rejected.

Check RabbitMQ UI: Message appears in inventory_dead_letter_queue.

Worker does not crash or loop.

Scenario C: Load Balancing (Competing Consumers)
Start OrderQueueApp.

Start InventoryWorker (Instance 1).

Right-click InventoryWorker -> Debug -> Start New Instance (Instance 2).

Run the Flood Script in PowerShell:

PowerShell

# Send 20 orders rapidly
$apiUrl = "http://localhost:5000/orders" 
1..20 | ForEach-Object {
    Invoke-RestMethod -Method Post -Uri $apiUrl -ContentType "application/json" -Body (@{ productName = "Load Test $_"; quantity = 1 } | ConvertTo-Json)
}
Observation:

Watch the two Inventory Console windows.

They will process messages in alternating order (Round Robin).

📦 Tech Stack
.NET 8/9 (C#)

RabbitMQ.Client v7.0 (Async-only implementation)

Microsoft.Extensions.Hosting (BackgroundService / Worker)

RabbitMQ Server (Local Instance)                                                                    [ DLQ: inventory_dead_letter ]