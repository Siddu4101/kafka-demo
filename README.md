# Kafka Overview 🚀

![Apache Kafka architecture infographic](<./Apache Kafka Architecture Infographic.png>)

## 1. Kafka at a glance 🌐

### What is Kafka? 📡

Kafka is a distributed event-streaming platform.

### Why use Kafka? 🤔

Consider an e-commerce platform. When a customer places an order, several downstream services may need to know about it, including inventory, notifications, payments, packaging, and delivery.

With direct, synchronous REST calls, this can become difficult as the number of users and services grows:

1. The Order Service depends on each downstream service.
2. A downstream service may be unavailable.
3. Adding a service requires changing the Order Service.
4. Synchronous calls increase response time.

### Without Kafka: direct communication 🔗

The Order Service must communicate with every downstream service directly.

```mermaid
flowchart LR
    Order["Order Service<br/>Create order"] --> Email["Email Service"]
    Order --> Inventory["Inventory Service"]
    Order --> Invoice["Invoice Service"]
    Order --> Delivery["Delivery Service"]
```

### With Kafka: event-driven communication 🌊

Kafka acts as an intermediary: the producer publishes events to a topic, and consumers read those events.

```mermaid
flowchart LR
    Order["Order Service<br/>Producer"] -->|"Publishes: Order Created event"| Kafka[("Apache Kafka<br/>Stores and distributes events")]
    Kafka --> Email["Email Service<br/>Consumer"]
    Kafka --> Inventory["Inventory Service<br/>Consumer"]
    Kafka --> Invoice["Invoice Service<br/>Consumer"]
    Kafka --> Delivery["Delivery Service<br/>Consumer"]
```

## 2. Core Kafka concepts 🧩

### Producer 📤

A producer is an application that sends messages or events to Kafka.

Example: the Order Service publishes an `OrderCreated` event.

Sample message:

```java
kafkaTemplate.send(
    "order-events", // Topic
    "101",          // Key used for partition selection
    "Order Created" // Value, serialized to bytes before sending
);
```

| Field | Meaning |
| --- | --- |
| Topic | Destination topic |
| Partition | Optional target partition |
| Key | Used for partition selection |
| Value | Actual message |
| Timestamp | Record timestamp |
| Headers | Additional metadata |

#### Record accumulator and batching 📦

Instead of sending every record individually, the producer temporarily stores records in memory and groups them into batches. The Record Accumulator handles this.

The sender thread sends the batches and is responsible for:

1. Picking ready batches from the accumulator.
2. Sending requests to the appropriate brokers.
3. Handling broker responses.
4. Managing retries when configured and appropriate.

#### Retries and producer idempotency 🔁

Imagine the producer sends a message to a Kafka broker, but the broker does not respond because of a temporary network issue. The producer can retry sending the message. If the broker received the message but its acknowledgement was lost, a retry could otherwise append a duplicate.

```mermaid
sequenceDiagram
    participant Producer
    participant Broker
    Producer->>Broker: Send Message A
    Broker->>Broker: Receive Message A
    Note over Producer,Broker: Acknowledgement gets lost
    Producer->>Broker: Retry Message A
    Note over Broker: Idempotence prevents a duplicate append
```

With idempotence enabled, Kafka uses producer IDs and sequence numbers to identify and reject duplicate retries. If the same producer sends the same sequence again, Kafka can check its existing history.

### Consumer 📥

A consumer is an application that reads messages or events from Kafka.

Example: the Email Service reads the `OrderCreated` event.

Consumers usually read messages by polling rather than through a push-based mechanism. They track their position using offsets. After a restart, a consumer resumes from the last committed offset; whether a record is processed again depends on when its offset is committed.

#### Consumer offsets and commits 🎯

Suppose a partition contains:

| Offset | Message |
| --- | --- |
| 0 | Order 101 |
| 1 | Order 102 |
| 2 | Order 103 |
| 3 | Order 104 |
| 4 | Order 105 |

Imagine the consumer has successfully processed messages up to offset 2. Kafka remembers where the consumer group should resume through an offset commit.

A committed offset is the next position from which the consumer group should resume consuming. In this example, offsets 0, 1, and 2 have been processed, and the committed position is 3:

| Offset | Status |
| --- | --- |
| 0 | Processed |
| 1 | Processed |
| 2 | Processed |
| 3 | Pending |
| 4 | Pending |

**Committed offset: 3**

There are two ways to commit offsets:

1. **Automatic:** Kafka commits after the consumer reads the record, regardless of whether processing is complete. If the consumer crashes before processing finishes, some events may be missed.
2. **Manual:** The application commits offsets through code.

#### Delivery semantics: at-most-once, at-least-once, and exactly-once ⚖️

Suppose a consumer receives this event and needs to update the order status in its database:

```text
Order ID: 101
Amount: ₹500
```

**A. At-most-once**

Commit the offset before processing the message:

1. Fetch the message.
2. Commit the offset.
3. Process the message.

If the application crashes between steps 2 and 3, the message might never be processed again. The possible risk is message loss.

**B. At-least-once**

Process the message first, then commit the offset:

1. Fetch the message.
2. Process the message.
3. Commit the offset.

If the application crashes between steps 2 and 3, Kafka may deliver the same message again after restart. The possible risk is duplicate processing.

**C. Exactly-once**

The goal is to ensure that an event's effects are reflected exactly once within a defined processing boundary. Kafka supports transactional processing that can atomically combine consumed offsets and produced Kafka records. You may also need idempotency, database transactions, or an outbox/inbox design.

| Delivery type | Main risk |
| --- | --- |
| At-most-once | Message loss |
| At-least-once | Duplicate processing |
| Exactly-once | Requires appropriate transactional boundaries |

A useful real-world principle is that at-least-once delivery with idempotent processing is a common and practical design for reliable applications. For example, if Order 101 is processed twice, database logic should avoid creating two separate payments or applying the same business operation twice.

#### Idempotent consumer example 🛡️

**Question:** “Your Kafka consumer processes a payment successfully, but the application crashes before committing the offset. What will happen?”

**Answer:** Kafka will redeliver the message because the offset was not committed. This can result in duplicate processing. To prevent duplicate business operations, implement an idempotent consumer using a unique event ID and a database table with a unique constraint. Store the processed event ID and perform the business operation in the same database transaction. If Kafka redelivers the message, the business operation will not be repeated.

#### Producer vs. consumer idempotency 🧾

These concepts solve different problems:

| Feature | Producer idempotency | Consumer idempotency |
| --- | --- | --- |
| Purpose | Prevent duplicate records from producer retries | Prevent duplicate business operations |
| Implemented by | Kafka producer | Consumer application |
| Mechanism | Producer ID and sequence numbers | Event ID and database tracking |
| Example | Avoid duplicate Kafka record append | Avoid duplicate payment deduction |

Kafka uses producer IDs and sequence numbers to detect duplicate retry requests. Consumer idempotency is implemented in application logic, such as database tracking.

For example:

1. The consumer receives Order 101.
2. A database transaction successfully deducts ₹500.
3. The database transaction commits.
4. The application crashes before the Kafka offset is committed.
5. Kafka redelivers Order 101. The consumer finds that it is already recorded in the database and skips the operation.

### Topic 🗂️

A topic is a logical category or name where messages are published.

Examples: `order-events`, `payment-events`.

### Partitions and ordering 🧱

A topic is divided into partitions to allow scalability and parallel processing. Each partition is an ordered, append-only log.

For example, `order-events` can have three partitions:

```text
order-events
├── P0
├── P1
└── P2
```

The producer chooses the topic by its name. For partition selection, it can send a key, which is used with hashing or other logic to select a partition. If no key is provided and the topic has multiple partitions, Kafka uses its default algorithm to distribute messages across them.

Kafka does not store all events for a partition in a single file. A partition is divided into multiple segments. After a threshold is reached, a new segment is created; the older segment becomes inactive, and the latest segment becomes active and receives incoming events.

#### Log compaction 🧹

If an application needs only the latest profile for each user rather than the complete history, log compaction can help:

- Compaction works based on the message key.
- It does not immediately remove old records when a new message arrives.
- It preserves the latest known value for each key.
- Offsets are not renumbered, so gaps may appear after compaction.

Before compaction, the log contains five records:

| Offset | Key | Value |
| --- | --- | --- |
| 0 | `user-1` | Alice |
| 1 | `user-2` | Bob |
| 2 | `user-1` | Alice Smith |
| 3 | `user-3` | Charlie |
| 4 | `user-1` | Alice Johnson |

Eventually, older records for keys with newer values can be removed:

| Offset | Key | Value | Status |
| --- | --- | --- | --- |
| 1 | `user-2` | Bob | Latest |
| 3 | `user-3` | Charlie | Latest |
| 4 | `user-1` | Alice Johnson | Latest |

#### Tombstones 🗑️

To delete `user-2` from a compacted topic, publish a record with a null value:

```text
Key   = user-2
Value = null
```

This tells Kafka's compaction mechanism that the key should be deleted.

### Brokers 🖥️

A broker is a Kafka server that stores and serves messages. A Kafka cluster can contain multiple brokers.

Multiple brokers provide:

- **Scalability:** Distribute data and workload across servers.
- **Availability:** Continue operating when a broker fails, provided replicas are available.
- **Fault tolerance:** Maintain copies of partition data on different brokers through replication.

If a topic with three partitions is hosted on only one broker and that broker goes down, the data may be lost. Replication helps address this. Consider:

- Number of brokers = 3
- Number of partitions = 3
- Replication factor = 3

Topic: `order-events`

Illustrative replica distribution:

| Broker | P0 | P1 | P2 |
| --- | --- | --- | --- |
| Broker 1 | Leader | Follower | Follower |
| Broker 2 | Follower | Leader | Follower |
| Broker 3 | Follower | Follower | Leader |

Each partition has one leader and two follower replicas. Replicas are distributed across brokers.

#### Leaders and followers 👑

For each partition, Kafka elects one replica as the leader. The other replicas become followers.

For partition 0:

| Broker | Role | Responsibility |
| --- | --- | --- |
| Broker 1 | Leader | Handles producer writes and consumer reads |
| Broker 2 | Follower | Replicates leader data |
| Broker 3 | Follower | Replicates leader data |

Here's how replication works:

1. The producer sends a message to the partition leader.
2. The leader appends the message to its log.
3. Followers fetch and replicate the leader's data.
4. Followers keep their replicas synchronized with the leader.

By default, producers write to the leader, and consumers fetch from the leader.

#### What happens when a leader goes down? 🚨

Suppose Broker 1, the leader for a partition, crashes:

```mermaid
flowchart LR
    subgraph Before["Before failure"]
        B1["Broker 1<br/>Leader"]
        B2["Broker 2<br/>Follower"]
        B3["Broker 3<br/>Follower"]
    end
    Before --> Failure["Broker 1 crashes"]
    Failure --> After
    subgraph After["After failure"]
        B1Down["Broker 1<br/>Down"]
        B2Leader["Broker 2<br/>New Leader"]
        B3Follower["Broker 3<br/>Follower"]
    end
```

### Consumer groups 👥

A consumer group is a group of consumers that work together to consume messages from a topic. Kafka distributes the topic's partitions among consumers in the group.

A consumer group can consume all the partitions of a topic. A topic can also be used by multiple consumer groups at the same time. For example, an `order-events` topic can be consumed by an `email-notification-consumer-group` and a `payment-consumer-group`; each group tracks its progress independently.

Example: the `order-consumer-group` has two consumers and the `order-events` topic has three partitions:

```mermaid
flowchart LR
    subgraph Topic["order-events"]
        P0["P0"]
        P1["P1"]
        P2["P2"]
    end
    subgraph Group["order-consumer-group"]
        C1["Consumer 1"]
        C2["Consumer 2"]
    end
    C1 --> P0
    C2 --> P1
    C2 --> P2
```

One consumer can consume events from one or more partitions. If there are more consumers than partitions, the extra consumers will be idle. Therefore, to keep all consumers active, the number of consumers should not exceed the number of partitions.

## 3. How Kafka stores messages 💾

- When a producer publishes an event, it is appended to the end of a topic partition. This maintains order within that partition.
- Each event receives an offset in its partition. Consumers use offsets to identify their position and determine where to resume.
- Events are not deleted automatically after consumption. They are deleted according to the retention policy.

## 4. Kafka architecture 🏗️

### Kafka controller 🎛️

Who manages the Kafka cluster itself?

- Who knows how many brokers are available?
- Who decides which broker becomes the leader of a partition?
- Who manages partition assignments?
- What happens when a broker crashes?

The Kafka Controller handles cluster coordination and metadata management:

```mermaid
flowchart TB
    Controller["Kafka Controller<br/>Cluster coordination and metadata management"]
    Controller --> Broker1["Broker 1<br/>Partition replicas"]
    Controller --> Broker2["Broker 2<br/>Partition replicas"]
    Controller --> Broker3["Broker 3<br/>Partition replicas"]
```

### ZooKeeper 🧭

Historically, Kafka used a separate system called Apache ZooKeeper to manage cluster coordination and metadata. ZooKeeper was responsible for:

- Tracking broker registrations.
- Maintaining cluster metadata.
- Helping elect the Kafka controller.
- Coordinating cluster-level changes.

```mermaid
flowchart LR
    ZooKeeper["ZooKeeper Ensemble<br/>External coordination system"] --> Cluster["Kafka Cluster<br/>Controller and brokers"]
    Cluster --> Broker1["Broker 1"]
    Cluster --> Broker2["Broker 2"]
```

The disadvantage was that Kafka depended on another distributed system. In newer versions, KRaft (Kafka Raft Metadata mode) removes this ZooKeeper dependency.

### KRaft ⚙️

KRaft lets Kafka manage its own cluster metadata using a consensus protocol based on Raft.

```mermaid
flowchart TB
    subgraph Quorum["Raft Controller Quorum"]
        C1["Controller 1 · Active"]
        C2["Controller 2"]
        C3["Controller 3"]
        C1 --- C2
        C2 --- C3
        C3 --- C1
    end
    Quorum --> Metadata["Replicated metadata log using Raft"]
    Metadata --> Brokers["Kafka Brokers"]
    Brokers --> B1["Broker 1"]
    Brokers --> B2["Broker 2"]
    Brokers --> B3["Broker 3"]
```

| Kafka Controller | Partition leader |
| --- | --- |
| Manages cluster metadata | Manages one partition's data |
| Coordinates broker and partition changes | Handles partition reads and writes |
| One active metadata controller in the quorum | One leader per partition |
| Cluster-level responsibility | Partition-level responsibility |

For example, imagine a topic has three partitions:

| Partition | Leader broker |
| --- | --- |
| P0 | Broker 1 |
| P1 | Broker 2 |
| P2 | Broker 3 |

The Kafka controller could be running on Broker 2 in combined mode, but that does not mean Broker 2 leads all partitions.

**Remember:** The controller manages the cluster; the partition leader handles the data for its partition.
