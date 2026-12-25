# 🚀 Setup

1. **Pull the Apache Kafka image:**

   ```powershell
   docker pull apache/kafka:4.4.0
   ```

2. **Start the server:**

   ```powershell
   docker run -itd --name kafka -p 9092:9092 apache/kafka:4.4.0
   docker ps
   docker logs -f kafka
   ```

   The image's default configuration uses KRaft, with the broker and controller roles on the same node. Press `Ctrl+C` to stop following the logs; this does not stop the container.

## 🧪 Demos

### 1. Simple producer-consumer demo

1. **Create a topic:**

   ```powershell
   docker exec -it kafka `
     /opt/kafka/bin/kafka-topics.sh `
     --create `
     --topic demo-orders `
     --bootstrap-server localhost:9092 `
     --partitions 1 `
     --replication-factor 1
   ```

   Expected response:

   ```text
   Created topic demo-orders.
   ```

   - `demo-orders`: topic name
   - `--bootstrap-server localhost:9092`: address of the Kafka broker that the client connects to initially. The broker supplies cluster metadata; this is not the KRaft controller endpoint.
   - `--partitions 1`: create the topic with one partition
   - `--replication-factor 1`: create one replica of each partition

2. **Start a consumer** in a new terminal:

   ```powershell
   docker exec -it kafka `
     /opt/kafka/bin/kafka-console-consumer.sh `
     --topic demo-orders `
     --from-beginning `
     --bootstrap-server localhost:9092
   ```

   `--from-beginning` starts a new consumer at the earliest available offset. Without it, a new consumer starts at the latest offset and reads new messages.

3. **Start a producer** in another terminal:

   ```powershell
   docker exec -it kafka `
     /opt/kafka/bin/kafka-console-producer.sh `
     --topic demo-orders `
     --bootstrap-server localhost:9092
   ```

   Type a message and press Enter. It will appear in the consumer terminal.

   ![Simple producer-consumer demo](resource/simpleProducerConsumer.png)


### 2. Partitioning, offsets, and key-based routing for a partitioned topic

This demo uses a topic with three partitions. First, send messages without a partition key to observe the default partitioning behavior. It appears sticky: messages stay on one partition for a batch, then shift to another. Next, send messages with a key to see messages with the same key routed to the same partition.

1. **Create a topic with three partitions:**

  ```powershell
  docker exec -it kafka `
    /opt/kafka/bin/kafka-topics.sh `
    --create `
    --topic partition-demo `
    --bootstrap-server localhost:9092 `
    --partitions 3 `
    --replication-factor 1
  ```

2. **Verify the topic's partition configuration:**

  ```powershell
  docker exec -it kafka `
    /opt/kafka/bin/kafka-topics.sh `
    --describe `
    --topic partition-demo `
    --bootstrap-server localhost:9092
  ```

3. **Start a consumer** in a new terminal. It consumes from all partitions and displays each message's partition, offset, and key:

  ```powershell
  docker exec -it kafka `
    /opt/kafka/bin/kafka-console-consumer.sh `
    --topic partition-demo `
    --bootstrap-server localhost:9092 `
    --from-beginning `
    --property print.partition=true `
    --property print.offset=true `
    --property print.key=true
  ```

4. **Start a producer without a key** in another terminal. Messages use the default partitioning behavior:

  ```powershell
  docker exec -it kafka `
    /opt/kafka/bin/kafka-console-producer.sh `
    --topic partition-demo `
    --bootstrap-server localhost:9092
  ```

  ![Messages routed using default partitioning](resource/stickyPartitioningWhenNoKeyPassed.png)

5. **Start a producer with a key** in another terminal. Messages are routed to a partition based on their key:

  ```powershell
  docker exec -it kafka `
    /opt/kafka/bin/kafka-console-producer.sh `
    --topic partition-demo `
    --bootstrap-server localhost:9092 `
    --property parse.key=true `
    --property key.separator=:
  ```

  Type a message with the key and value separated by `:`, then press Enter. It will appear in the consumer terminal.

  ![Messages routed using partition keys](resource/PartitionRouteWithPartitionKey.png)