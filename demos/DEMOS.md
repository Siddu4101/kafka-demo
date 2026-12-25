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


### 2. partitioning, offsets and keybased routing for patitioned topic
Considering we have 1 topic with 3 partitions first time we are not passing the parttion key so the messages  send to consumer based on default partitioning(looks to be sticky (sticks to 1 partition after a batch shifts to another)), In the second case we are passing the partition key so based on the key, the messages will be routed to the same partition.

a. **Create a topic with 3 partitions:**

   ```powershell
docker exec -it kafka `
  /opt/kafka/bin/kafka-topics.sh `
  --create `
  --topic partition-demo `
  --bootstrap-server localhost:9092 `
  --partitions 3 `
  --replication-factor 1
   ```


   b. verify
   docker exec -it kafka `
  /opt/kafka/bin/kafka-topics.sh `
  --describe `
  --topic partition-demo `
  --bootstrap-server localhost:9092

  c. create a consumer that consumes from all partitions of the topic partition-demo and shows metadata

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

   d. create a producer that produces messages to the topic partition-demo without key so the messages will be routed via default partitioning (looks to be sticky (sticks to 1 partition after a batch shifts to another))

   ```powershell  
   docker exec -it kafka `
  /opt/kafka/bin/kafka-console-producer.sh `
  --topic partition-demo `
  --bootstrap-server localhost:9092
   ```
C:\Users\Sid\Learning\kafka-demo\demos\resource\stickyPartitioningWhenNoKeyPassed.png


   e. create a producer that produces messages to the topic partition-demo with key so the messages will be routed to the partition based on the key

   ```powershell  
docker exec -it kafka `
  /opt/kafka/bin/kafka-console-producer.sh `
  --topic partition-demo `
  --bootstrap-server localhost:9092 `
  --property parse.key=true `
  --property key.separator=:
   ```

   Type a message with key and value separated by `:` and press Enter. It will appear in the consumer terminal.

C:\Users\Sid\Learning\kafka-demo\demos\resource\PartitionRouteWithPartitionKey.png