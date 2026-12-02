# Payment Service

A service for order payments. It stores payments in MongoDB and sends payment results to Order Service through Kafka.

## Payment flow

The client sends `POST /api/v1/payments` with an order ID and an `Idempotency-Key` header. The service checks the order owner and status, reads the order total, and calls an external random number API. An even number produces `SUCCESS`, and an odd number produces `FAILED`. Payments are simulated.

The Order Service and random API calls finish before the MongoDB transaction starts. The transaction saves the payment and its outbox event together. The outbox then publishes `CREATE_PAYMENT` to Kafka. Order Service marks an eligible order as `PAID` when it processes a successful payment.

## Order total

Payment uses the total stored in the order. Changing a product price in the catalog does not change the total of an existing order. Editing the order items updates its total and revision.

## Retrying requests

If a response is lost or a request times out, retry with the same `Idempotency-Key`. If the payment has already been saved, the service returns the original result. Reusing the key for a different order returns a conflict.

After a `FAILED` payment, you can try again with a new key. Only one successful payment is allowed per order. Concurrent requests may call the external API more than once, but only one payment is stored for the same user and key.

## Limitations

- Order status updates are asynchronous. An order may remain `NEW` for a while after the payment returns `SUCCESS`. The outbox retries event delivery if Kafka is unavailable.
- An order can change between validation and payment result processing. If it is cancelled or edited, Order Service rejects the event and sends it to a dead-letter topic (DLT). A successful payment keeps its `SUCCESS` status and remains included in payment totals. These cases require manual review and resolution.
- Events in the DLT require manual investigation and replay when appropriate.
- If the external API fails, retry the payment request with the same key.

## Payment totals

Totals include only payments with the `SUCCESS` status. The date range includes `from` and excludes `to`. Users can view their own payment total, and administrators can view the total across all users.

## Database setup

Run MongoDB as a replica set so the payment and outbox can share a transaction. The Liquibase changelog is intended for a fresh payment schema. Databases that already ran the previous payment flow need a separate migration plan before upgrading.
