# 📦 Order Processing Architecture Before Kafka

> Note: you can checkout to `order-service-without-kafka` branch to see the code for this architecture.

## 1. Current demo: direct calls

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

- 🔓 Kafka reduces direct dependency between order processing and downstream services.
- ⚙️ Consumers can be deployed and scaled independently.
- 📝 Kafka is configured in this project, but order events are **not implemented yet**. Event retries and consistency between saving an order and publishing its event still need to be handled.
