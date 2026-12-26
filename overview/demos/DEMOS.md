# Kafka Demo Guide

## Contents

- [Kafka Demo Guide](#kafka-demo-guide)
  - [Contents](#contents)
  - [Setup](#setup)
  - [Demos](#demos)
    - [1. Basic Kafka Producer and Consumer](#1-basic-kafka-producer-and-consumer)
    - [2. Partitioning, Offsets, and Key-Based Routing](#2-partitioning-offsets-and-key-based-routing)
    - [3. Consumer Groups and Partition Assignment](#3-consumer-groups-and-partition-assignment)
    - [4. Consumer Offsets and Restart Behavior](#4-consumer-offsets-and-restart-behavior)

## Setup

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

## Demos

### 1. Basic Kafka Producer and Consumer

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


### 2. Partitioning, Offsets, and Key-Based Routing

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

### 3. Consumer Groups and Partition Assignment

This demo starts three consumers in one consumer group and shows how Kafka distributes the topic's three partitions among them.

1. **Create a topic with three partitions:**

   ```powershell
   docker exec -it kafka `
     /opt/kafka/bin/kafka-topics.sh `
     --create `
     --topic consumer-group-demo `
     --bootstrap-server localhost:9092 `
     --partitions 3 `
     --replication-factor 1
   ```

2. **Verify the topic's partition configuration:**

   ```powershell
   docker exec -it kafka `
     /opt/kafka/bin/kafka-topics.sh `
     --describe `
     --topic consumer-group-demo `
     --bootstrap-server localhost:9092
   ```

3. **Start three consumers** in three separate terminals. They will join the same consumer group, which distributes the topic's partitions among its consumers. Each consumer displays the partition, offset, and key for every message it receives. Run the following command once in each terminal:

   ```powershell
   docker exec -it kafka `
     /opt/kafka/bin/kafka-console-consumer.sh `
     --topic consumer-group-demo `
     --bootstrap-server localhost:9092 `
     --property print.partition=true `
     --property print.offset=true `
     --property print.key=true `
     --group demo-group
   ```

4. **Check the consumer group details** in a new terminal:

   ```powershell
   docker exec -it kafka `
     /opt/kafka/bin/kafka-consumer-groups.sh `
     --bootstrap-server localhost:9092 `
     --describe `
     --group demo-group
   ```

   Example output:

   ```text
   GROUP       TOPIC                 PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG  CONSUMER-ID                                           HOST        CLIENT-ID
   demo-group  consumer-group-demo   0          0               0               0    console-consumer-2675fa1b-dfae-4800-bfd8-c4eba3a25529  /127.0.0.1  console-consumer
   demo-group  consumer-group-demo   2          0               0               0    console-consumer-e74a5690-5483-4016-9655-e45d8c51903a  /127.0.0.1  console-consumer
   demo-group  consumer-group-demo   1          0               0               0    console-consumer-49ae8ad0-b2e9-424e-8b4d-6224c8895e72  /127.0.0.1  console-consumer
   ```

5. **Start a producer** in another terminal. Messages are distributed among the consumers according to their assigned partitions:

   ```powershell
   docker exec -it kafka `
     /opt/kafka/bin/kafka-console-producer.sh `
     --topic consumer-group-demo `
     --bootstrap-server localhost:9092 `
     --property parse.key=true `
     --property key.separator=:
   ```

   If there are more consumers than partitions, some consumers remain idle. If the number of consumers changes, Kafka rebalances the partitions among the active consumers.

   ![Producer messages in the consumer group](resource/PerConsumerPartitionProducer.png)

   ![Messages received by each consumer](resource/PerConsumerPartitionConsumers.png)

6. **Delete a consumer and check the consumer group details again** in a new terminal:

   ```powershell
   docker exec -it kafka `
     /opt/kafka/bin/kafka-consumer-groups.sh `
     --bootstrap-server localhost:9092 `
     --describe `
     --group demo-group
   ```

### 4. Consumer Offsets and Restart Behavior

This demo shows how a consumer group resumes from its last committed offset after the consumer stops. Messages produced while the consumer is offline remain in the topic and are consumed when it restarts.

The consumer must use a consumer group, and its offsets must be committed to Kafka, for it to resume from its previous position.

1. **Create a topic:**

   ```powershell
   docker exec -it kafka `
     /opt/kafka/bin/kafka-topics.sh `
     --create `
     --topic consumer-offset-demo `
     --bootstrap-server localhost:9092 `
     --partitions 1 `
     --replication-factor 1
   ```

2. **Start a consumer** in a new terminal. It consumes from the topic, displays each message's offset, and joins the consumer group:

   ```powershell
   docker exec -it kafka `
     /opt/kafka/bin/kafka-console-consumer.sh `
     --topic consumer-offset-demo `
     --bootstrap-server localhost:9092 `
     --property print.offset=true `
     --group consumer-offset-demo-group
   ```

3. **Start a producer** in another terminal:

   ```powershell
   docker exec -it kafka `
     /opt/kafka/bin/kafka-console-producer.sh `
     --topic consumer-offset-demo `
     --bootstrap-server localhost:9092
   ```

4. **Send three messages** using the producer. Confirm that the consumer receives them, then wait at least five seconds for the default automatic offset commit to occur.

5. **Stop the consumer** by pressing `Ctrl+C` in its terminal.

6. **Send three more messages** using the producer while the consumer is stopped.

7. **Check the consumer group's offsets and lag** in a new terminal:

   ```powershell
   docker exec -it kafka `
     /opt/kafka/bin/kafka-consumer-groups.sh `
     --bootstrap-server localhost:9092 `
     --describe `
     --group consumer-offset-demo-group
   ```

   Example output while the consumer is stopped:

   ```text
   Consumer group 'consumer-offset-demo-group' has no active members.

   GROUP                      TOPIC                PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG  CONSUMER-ID  HOST  CLIENT-ID
   consumer-offset-demo-group consumer-offset-demo 0          3               6               3    -            -     -
   ```

   `CURRENT-OFFSET` is the next offset the consumer will read. In this example, three messages have been committed, three more are available, and the consumer group has a lag of three.

You should eventually see:
- CURRENT-OFFSET: 3 -- next offset to be read by the consumer
- LOG-END-OFFSET: 6 -- last offset produced to the topic
- LAG: 3 -- pending messages to be consumed from the topic

1. **Restart the consumer** by running the same consumer command again. It resumes at offset 3 and consumes the messages produced while it was offline.

   ![Consumer offset handling across consumer restarts](resource/offsetHandleWithinConsumerGroupOverRestartsOfConsumer.png)
