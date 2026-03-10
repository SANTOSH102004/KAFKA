# Real-Time Order Processing System

A beginner-friendly Apache Kafka and Python project demonstrating the Producer-Consumer pattern for real-time event streaming.

## 📋 Project Overview

This project implements a simple order processing system that showcases:
- **Apache Kafka** as the event streaming platform
- **Kafka Producer** that generates and sends order events
- **Kafka Consumer** that listens and processes orders in real-time
- **Docker** for easy local Kafka setup

### Key Features:
- ✅ Simple, easy-to-understand code with detailed comments
- ✅ Real-time order event generation and processing
- ✅ Docker Compose setup for Kafka + Zookeeper
- ✅ Order statistics and revenue tracking
- ✅ Graceful shutdown handling

## 🏗️ Project Structure

```
kafka/
├── docker-compose.yml          # Docker configuration for Kafka & Zookeeper
├── producer.py                 # Kafka Producer - sends orders
├── consumer.py                 # Kafka Consumer - reads orders
├── requirements.txt            # Python dependencies
└── README.md                   # This file
```

## 📊 Architecture

```
┌─────────────────────────────────────────────────────────────┐
│                     Kafka Broker (9092)                      │
│                                                               │
│  ┌──────────────────────────────────────────────────────┐   │
│  │          Topic: "order-events"                       │   │
│  │  (Stores order messages for consumers to read)       │   │
│  └──────────────────────────────────────────────────────┘   │
│                           ▲                                  │
│                           │                                  │
│          ┌────────────────┴────────────────┐                │
│          │                                 │                │
│    Producer sends orders            Consumer reads orders   │
│          │                                 │                │
│          ▼                                 ▼                │
│    producer.py                      consumer.py            │
│  (Every 2 seconds)              (Continuous listening)     │
└─────────────────────────────────────────────────────────────┘
```

## 🚀 Quick Start

### Prerequisites

- **Docker** and **Docker Compose** installed
- **Python 3.7+** installed
- Git (optional)

### Step 1: Start Kafka with Docker Compose

Navigate to the project directory and start the Kafka and Zookeeper services:

```bash
docker-compose up -d
```

This command:
- Starts Zookeeper (coordinates Kafka cluster)
- Starts Kafka broker on port 9092
- Runs in detached mode (background)

**Verify Kafka is running:**
```bash
docker-compose ps
```

You should see both `zookeeper` and `kafka` services with status "Up".

### Step 2: Create the Kafka Topic

Wait about 10-15 seconds for Kafka to fully initialize, then create the `order-events` topic:

```bash
docker-compose exec kafka kafka-topics --create \
  --bootstrap-server localhost:9092 \
  --topic order-events \
  --partitions 1 \
  --replication-factor 1
```

**Verify the topic was created:**
```bash
docker-compose exec kafka kafka-topics --list \
  --bootstrap-server localhost:9092
```

You should see `order-events` in the list.

### Step 3: Install Python Dependencies

Create a virtual environment (recommended):

**On Windows:**
```bash
python -m venv venv
venv\Scripts\activate
```

**On macOS/Linux:**
```bash
python3 -m venv venv
source venv/bin/activate
```

Install the required packages:
```bash
pip install -r requirements.txt
```

### Step 4: Run the Consumer (Terminal 1)

Open a terminal and start the consumer:

```bash
python consumer.py
```

You should see:
```
================================================================================
Kafka Consumer: Real-Time Order Processing System
================================================================================
Started at: 2026-03-10 14:30:45
Listening for orders on 'order-events' topic...
Press Ctrl+C to stop.
```

**The consumer is now waiting for messages!**

### Step 5: Run the Producer (Terminal 2)

Open a second terminal and start the producer:

```bash
python producer.py
```

You should see:
```
============================================================
Kafka Producer: Real-Time Order Processing System
============================================================
Starting to send orders to the 'order-events' topic...
Press Ctrl+C to stop.

[Order #1] Order ID: 45723 | Product: Laptop       | Qty: 2 | Price: $892.50
[Order #2] Order ID: 78912 | Product: Mouse        | Qty: 1 | Price: $25.99
[Order #3] Order ID: 34567 | Product: Keyboard     | Qty: 3 | Price: $89.00
...
```

### Step 6: Watch Both Terminals

**Producer Terminal:** Shows orders being sent
**Consumer Terminal:** Shows orders being received and processed

```
[Message #1] Order ID: 45723 | Product: Laptop       | Quantity: 2 | Price: $892.50
[Message #2] Order ID: 78912 | Product: Mouse        | Quantity: 1 | Price: $25.99
[Message #3] Order ID: 34567 | Product: Keyboard     | Quantity: 3 | Price: $89.00
  └─ Total orders processed: 5 | Total revenue: $2,456.23
```

## 🎓 How It Works: The Kafka Architecture

### Producer (producer.py)

1. **Connects to Kafka Broker** on `localhost:9092`
2. **Generates Orders** with random products and quantities
3. **Serializes to JSON** for easy transmission
4. **Sends to Topic** `order-events` every 2 seconds
5. **Acknowledges** when Kafka confirms receipt

```python
producer = KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

producer.send('order-events', value=order)
```

### Consumer (consumer.py)

1. **Connects to Kafka Broker** on `localhost:9092`
2. **Joins Consumer Group** `order-processing-group` (for offset tracking)
3. **Subscribes to Topic** `order-events`
4. **Polls for Messages** continuously
5. **Deserializes JSON** back to Python dictionaries
6. **Processes and Displays** order information

```python
consumer = KafkaConsumer(
    'order-events',
    bootstrap_servers=['localhost:9092'],
    group_id='order-processing-group',
    value_deserializer=lambda m: json.loads(m.decode('utf-8'))
)

for message in consumer:
    order = message.value  # Already deserialized
    print(order)
```

### Topics and Partitions

- **Topic:** `order-events` - The named channel where all orders flow
- **Partition:** Messages are stored in order within a partition
- **Consumer Group:** Tracks which messages have been consumed

### Message Format

Each order message contains:
```json
{
    "order_id": 45723,
    "product_name": "Laptop",
    "quantity": 2,
    "price": 892.50,
    "timestamp": "2026-03-10T14:30:45.123456"
}
```

## 📝 Understanding the Code

### producer.py Breakdown

| Component | Purpose |
|-----------|---------|
| `KafkaProducer` | Sends messages to Kafka |
| `bootstrap_servers` | Location of Kafka broker |
| `value_serializer` | Converts Python objects to JSON bytes |
| `generate_order()` | Creates random sample orders |
| `producer.send()` | Sends order to topic |

### consumer.py Breakdown

| Component | Purpose |
|-----------|---------|
| `KafkaConsumer` | Receives messages from Kafka |
| `group_id` | Consumer group for offset tracking |
| `auto_offset_reset` | Start from 'earliest' or 'latest' |
| `value_deserializer` | Converts JSON bytes back to Python objects |
| `for message in consumer` | Continuously polls for new messages |

## 🛠️ Useful Docker Commands

**View logs:**
```bash
docker-compose logs kafka
docker-compose logs zookeeper
```

**Stop services:**
```bash
docker-compose stop
```

**Restart services:**
```bash
docker-compose restart
```

**Completely remove containers and volumes:**
```bash
docker-compose down
```

**Rebuild containers:**
```bash
docker-compose up --build
```

## 🔍 Debugging Tips

### Issue: "Connection refused" error
- **Solution:** Wait 20 seconds for Kafka to fully initialize before running producer/consumer

### Issue: Topic doesn't exist
- **Solution:** Create the topic using the command in Step 2

### Issue: No messages appearing in consumer
- **Cause:** Consumer group already consumed messages
- **Solution:** Change the `group_id` in `consumer.py` to a new name or delete the consumer group:
  ```bash
  docker-compose exec kafka kafka-consumer-groups --delete \
    --bootstrap-server localhost:9092 \
    --group order-processing-group
  ```

### Issue: Producer/Consumer won't connect
- **Solution:** Verify Kafka is running:
  ```bash
  docker-compose ps
  ```

## 🎯 Learning Objectives

After completing this project, you'll understand:

✅ **Event Streaming:** How Kafka enables real-time data flow
✅ **Producer Pattern:** How to send events to a message broker
✅ **Consumer Pattern:** How to listen for and process events
✅ **Topics:** Named channels for organizing message streams
✅ **Consumer Groups:** How multiple consumers share work
✅ **Serialization:** Converting data to/from bytes for transmission
✅ **Asynchronous Processing:** Non-blocking message handling

## 🚀 Next Steps & Enhancements

Try these extensions to deepen your learning:

1. **Filter Orders:** Consumer only processes orders above a certain price
2. **Multiple Consumers:** Run 2-3 consumer instances to process orders in parallel
3. **Error Handling:** Add retry logic for failed message sends
4. **Database Integration:** Save orders to a database instead of printing
5. **Web Dashboard:** Build a Flask/FastAPI endpoint to visualize orders
6. **Multiple Topics:** Create separate topics for `order-events`, `payment-events`, `shipping-events`
7. **Dead Letter Queue:** Handle and log failed messages

## 📚 Resources

- **Kafka Documentation:** https://kafka.apache.org/documentation/
- **kafka-python GitHub:** https://github.com/dpkp/kafka-python
- **Confluent Kafka Guide:** https://docs.confluent.io/platform/current/

## 📄 License

This project is open source and available under the MIT License.

## 💡 Tips for Beginners

- **Start Simple:** Understand producer/consumer basics before adding complexity
- **Read the Comments:** The code includes detailed explanations
- **Experiment:** Try changing order generation intervals, using different product names
- **Monitor Logs:** Use `docker-compose logs` to see what's happening
- **Ask Questions:** Refer to Kafka documentation when confused

---

**Happy Learning! 🎉**

For questions or feedback, feel free to reach out. This project is designed to make Kafka concepts accessible to everyone!
