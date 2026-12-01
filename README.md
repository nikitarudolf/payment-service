# Payment Service

A service for order payments. It stores payments in MongoDB and sends payment results to Order Service through Kafka.

## Payment flow

The client sends `POST /api/v1/payments` with an order ID and an `Idempotency-Key` header. The service checks the order owner and status, reads the order total, and calls an external random number API. An even number produces `SUCCESS`, and an odd number produces `FAILED`. Payments are simulated.

The payment and its event are saved in one transaction. The outbox then publishes a `CREATE_PAYMENT` event to Kafka. Order Service processes the event and marks the order as `PAID` when the payment succeeds.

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

## Upgrading from the previous payment flow

If the database was used with the previous saga implementation, resolve unfinished payment attempts and pending legacy outbox events before upgrading. The Order Service migration stops if any orders have the `PAYMENT_PENDING` status. These attempts and events require handling through the previous flow before switching to this version.
