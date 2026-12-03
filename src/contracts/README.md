# Data contracts

The shape of the messages that travel through Kafka and of the tables in PostgreSQL.

- The topics are defined in [`topics.yml`](topics.yml).
- The Avro files in [`avro/`](avro) are the source of truth of the topics that the generator writes, and each field has its description in the `doc` attribute.
- Flink writes `membership_events_enriched`, `mrr_movements` and `metrics`. It registers their schema itself, because its Avro format derives the schema from the table that declares it, so they follow the specification below. Flink declares every column nullable, so in the schemas it registers every field is a union with `null`; the tables below say when a field is really null.
- In the messages and the tables, money is never a `float`. The only rounding of money is the conversion of a local price to USD: `price × rate`, rounded to 2 decimals, half up. The metrics that come from a division (ARPA, NRR, customer churn and Quick Ratio) are written with 6 decimals.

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

### `Metric` (topic `metrics`)

One row per metric and dimension, with no key, in a single partition. The job writes a snapshot every 500 ms: all its rows share `emitted_at` and the last one is `snapshot_end`, because the rows of a snapshot can reach the topic in two transactions, so a consumer uses the latest snapshot that ended.

| Field          | Type                        | Description                                            |
| -------------- | --------------------------- | ------------------------------------------------------ |
| `metric`       | `string`                    | The name of the metric, see below                      |
| `dimension`    | `string`                    | `total`, a country, a plan or a movement type          |
| `window_start` | `long` (`timestamp-millis`) | Start of the 10-second window. Only in `movement` rows |
| `value`        | `decimal(24,6)`             | Value of the metric                                    |
| `emitted_at`   | `long` (`timestamp-millis`) | Time of the snapshot                                   |

| Metric                                    | Dimensions                                 | Value                                                                                                |
| ----------------------------------------- | ------------------------------------------ | ---------------------------------------------------------------------------------------------------- |
| `mrr_total`, `mrr_country`, `mrr_plan`    | `total`, `MX`, `CO`, `DO`, the 4 plans     | MRR in USD of the active customers                                                                   |
| `active_customers`                        | `total`, `MX`, `CO`, `DO`                  | Customers with a plan                                                                                |
| `arpa`                                    | `total`                                    | MRR divided by the active customers (no row without customers)                                       |
| `nrr`                                     | `total`                                    | Current MRR of the customers of the initial base divided by the MRR of that base                     |
| `customer_churn`                          | `total`                                    | Customers of the initial base that are not active divided by 100,000                                 |
| `quick_ratio`                             | `total`                                    | (new + expansion) divided by (contraction + churn), cumulative (no row without them)                 |
| `movement`                                | `new`, `expansion`, `contraction`, `churn` | MRR delta in the window of the `event_time`, for the last 6 windows                                  |
| `events_received`, `duplicates_discarded` | `total`                                    | Cumulative counters, duplicates included in the first                                                |
| `initial_customers`, `initial_mrr`        | `total`                                    | Customers of the initial base loaded so far and their MRR (the baseline)                             |
| `enriched_emitted`, `movements_emitted`   | `total`                                    | Cumulative number of messages written to `membership_events_enriched` and `mrr_movements`            |
| `newest_event_time`                       | `total`                                    | `event_time` of the newest event applied, in seconds since the epoch (no row before the first event) |

The MRR of the current state does not depend on the order of arrival: it is adjusted with the difference between what a customer contributed before and after each event, and a late event or a correction does not change it unless it is the latest event of the customer. The movements add the delta of every message of `mrr_movements`, corrections included, so the MRR of the metrics equals `initial_mrr` plus the sum of the stored movements.

## PostgreSQL

The tables are in [`../db/schema.sql`](../db/schema.sql). A trigger moves `updated_at` of `plans` on every change, and Flink uses it to know since when each price is in force. The seed, [`../db/seed.sql`](../db/seed.sql), replaces the content of both tables, so running it again restores the initial prices and rates.

### Stored movements

The verifier, a service of the platform, stores every message of `mrr_movements` that Flink commits. It reads with `isolation.level` set to `read_committed`, so a message of an aborted transaction never reaches the tables. It creates its tables when it starts, because `schema.sql` only runs the first time that PostgreSQL starts.

| Table              | Columns                                                                                                                                                                                        | Description                                                                                                                    |
| ------------------ | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------ |
| `stored_movements` | `kafka_partition`, `kafka_offset` (primary key), `event_id`, `customer_id`, `country`, `segment`, `event_time`, `mrr_delta_usd numeric(18,2)`, `movement_type`, `is_correction`, `received_at` | One row per message, corrections included                                                                                      |
| `stored_offsets`   | `kafka_partition` (primary key), `next_offset`                                                                                                                                                 | Where to resume. It is written in the same transaction as the rows, so a restart neither loses nor repeats                     |
| `stored_totals`    | `all_rows`, `all_sum`, `folded_rows`, `folded_sum`                                                                                                                                             | The running totals of every message, updated by each batch, and the subtotal of the messages that were folded out of the table |

A batch of messages, the offsets it reaches and the running totals are written in one transaction. The live view reads the running totals, which cost the same however many messages there are. When the system is paused, Verification asks for the exact sum, which adds up the messages still in the table and the folded subtotal. The messages older than 10 minutes are folded into the subtotal once a minute, so the table does not grow without limit and neither total changes. The MRR that Verification compares with the dashboard is `initial_mrr` plus that sum. "Reiniciar" empties `stored_movements` and `stored_offsets` and sets the totals of `stored_totals` back to zero.
