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
