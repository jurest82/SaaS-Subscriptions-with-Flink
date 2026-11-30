# Data contracts

The shape of the messages that travel through Kafka and of the tables in PostgreSQL.

- The topics are defined in [`topics.yml`](topics.yml).
- The Avro files in [`avro/`](avro) are the source of truth of the topics that the generator writes, and each field has its description in the `doc` attribute.
- Flink writes `membership_events_enriched` and `mrr_movements`. It registers their schema itself, because its Avro format derives the schema from the table that declares it, so they follow the specification below.
- Money is never a `float`. The only rounding is the conversion of a local price to USD: `price × rate`, rounded to 2 decimals, half up.

## Messages written by Flink

### `MembershipEventEnriched`

The seven fields of `MembershipEvent`, plus:

| Field                  | Type                        | Description                                                |
| ---------------------- | --------------------------- | ---------------------------------------------------------- |
| `previous_plan_id`     | `string` or null            | Plan of the customer before the event. Null if it had none |
| `previous_price_local` | `decimal(12,2)` or null     | Price that the customer was paying, in local currency      |
| `new_price_local`      | `decimal(12,2)` or null     | Price of the new plan, in local currency. Null in `churn`  |
| `currency`             | `string`                    | `COP`, `MXN` or `DOP`                                      |
| `fx_rate_to_usd`       | `decimal(18,8)`             | USD per unit of local currency applied to the new price    |
| `mrr_before_usd`       | `decimal(12,2)`             | MRR of the customer before the event                       |
| `mrr_after_usd`        | `decimal(12,2)`             | MRR of the customer after the event                        |
| `is_correction`        | `boolean`                   | True for the messages that correct an earlier one          |
| `processed_at`         | `long` (`timestamp-millis`) | Time at which Flink emitted the message                    |

### `MrrMovement`

| Field           | Type                        | Description                                       |
| --------------- | --------------------------- | ------------------------------------------------- |
| `event_id`      | `string`                    | Event that originated the movement                |
| `customer_id`   | `string`                    | Customer                                          |
| `country`       | `string`                    | `CO`, `MX` or `DO`                                |
| `segment`       | `string`                    | `pyme` or `contador`                              |
| `event_time`    | `long` (`timestamp-millis`) | Real time of the event                            |
| `mrr_delta_usd` | `decimal(12,2)`             | Change in the MRR of the customer, in USD         |
| `movement_type` | `string`                    | `new`, `expansion`, `contraction` or `churn`      |
| `is_correction` | `boolean`                   | True for the messages that correct an earlier one |
| `processed_at`  | `long` (`timestamp-millis`) | Time at which Flink emitted the message           |

The movement type follows the event type: `purchase` is `new`, `upgrade` is `expansion`, `downgrade` is `contraction` and `churn` is `churn`.

## PostgreSQL

The tables are in [`../db/schema.sql`](../db/schema.sql). The seed, [`../db/seed.sql`](../db/seed.sql), replaces the content of both tables, so running it again restores the initial prices and rates.
