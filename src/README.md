# 📦 Order Processing Architecture: Before and After Kafka

> Note: you can checkout to `order-service-without-kafka` branch to see the code for this architecture.

## A. Before Kafka

## 1. direct calls

```text
Client ──HTTP──► OrderController ──► OrderServiceImpl ──► OrderRepository ──► PostgreSQL
                                        │
                                        ├──Java call──► NotificationService
                                        └──Java call──► PaymentService
```

- 🌐 The controller handles order REST requests (`/api/v1/orders`).
- 💾 The order service reads and saves orders through the repository.
- 🔔💳 On create/update, it calls notification and payment; on delete, it calls notification.
- 🧪 These are simple classes in the **same application** and only log messages.

## 2. If notification and payment were separate applications

```text
┌────────────── Order application ──────────────┐
│ Client ──► Order API ──► OrderService ──► DB  │
└─────────────────────────┼─────────────────────┘
                          ├── REST/HTTP ──► Notification application
                          └── REST/HTTP ──► Payment application
```

- Each application exposes a REST API.
- The order service sends order details and waits for each response.
- They can be deployed independently, but the order service must know their endpoints.
- ℹ️ This is a possible deployment, **not the current implementation**. Only the order API is currently exposed over REST.

## 3. ⚠️ REST call pain points—and how Kafka helps

| Synchronous REST calls | Kafka event approach |
| --- | --- |
| The order service must know each service's address and API. | The order service publishes an order-change event to a Kafka topic. |
| It waits for notification and payment responses, so slow services can delay the order request. | Consumers process events independently; the order request doesn't wait for them. |
| If a downstream service is unavailable, the call can fail and affect order processing. | Kafka retains events for consumers to process when available, subject to correct configuration and error handling. |
| Adding a downstream service requires changing the order service to call it. | A new consumer can subscribe to the topic without adding another call in the order service. |

```text
Order service ──publish──► Kafka: order-topic ──► Notification consumer
                                          └─────► Payment consumer
```

- 🔓 Kafka removes the need for the order service to call each downstream service directly.
- ⚙️ Separate consumer groups can process the same event independently.

---

## B. ✅ After Kafka in this project

> Branch: `order-service-with-kafka`

After an order is created, updated, or deleted, the order service publishes its data as a JSON message to `order-topic`, keyed by order ID. The topic has one partition and one replica.

```text
REST request ──► Order service ──save/update/delete──► PostgreSQL
                         │
                         └──publish Order event──► order-topic
                                                     ├──► notification-service group
                                                     └──► payment-service group
```

`NotificationService` and `PaymentService` use separate consumer groups, so each receives the event independently. In this demo, both consumers only log their work.

### Inspect the Kafka data

Open [Kafka UI](http://localhost:8082) to inspect the local cluster:

- **Topic:** `order-topic` is created by the application if it does not already exist.  
  ![Kafka UI showing the order-topic topic](main/resources/static/topicFromKafkaUi.png)
- **Messages:** Order events published by create, update, and delete requests.  
  ![Kafka UI showing order messages](main/resources/static/messagesFromKafkaUi.png)
- **Consumer groups:** The independent `notification-service` and `payment-service` groups.  
  ![Kafka UI showing the consumer groups](main/resources/static/consumerGroupFromKafkaUi.png)

### Benefits and limitations

- **Benefit:** Consumers process events independently; new consumers can subscribe without adding calls to the order service.
