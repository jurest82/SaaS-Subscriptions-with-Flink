# CLAUDE.md: SaaS Subscriptions with Flink

Instructions for an AI agent working in this repository. Human-facing documentation is in `README.md` and `DECISIONES.md`.

## What this repository is

A platform, published at a URL, that simulates the memberships of a large SaaS, processes the membership events in real time with Apache Flink and shows the business metrics in a live dashboard. It is built from a requirements document, a PDF that is not part of the repository, so this section summarizes what the platform must do.

- **Mandatory components:** Apache Kafka with Schema Registry, Apache Flink, a MySQL or PostgreSQL database for plans and exchange rates, and a web interface. Containers or managed services are both allowed; one virtual machine with containers is enough.
- **Database:** `plans` (4 plans, Emprendedor, Pyme, Pro and Plus, with a monthly price in local currency for 3 countries: Colombia, Mexico and the Dominican Republic) and `fx_rates` (one rate per currency to USD).
- **Initial state:** pressing "Reiniciar" loads 100,000 active customers spread over the 3 countries and the 4 plans. The load is always identical.
- **Generator:** pressing "Iniciar" emits events to the topic `membership_events` with the fields `event_id`, `event_time`, `customer_id`, `country`, `segment` (`pyme` or `contador`), `event_type` (`purchase`, `upgrade`, `downgrade` or `churn`) and `plan_id` (the new plan, empty in `churn`). The default rate is 1,000 events per second, adjustable from 100 to 3,000. The mix is 30 % `purchase`, 30 % `upgrade`, 25 % `downgrade` and 15 % `churn`. The events are coherent (nobody upgrades without being a customer or cancels twice). The event does not carry the previous plan of the customer, so Flink must know it. 1 % of the events arrive duplicated with the same `event_id`, and 3 % arrive out of order with up to 30 seconds of delay.
- **Flink outputs:** `membership_events_enriched` (each event once, with the previous plan, the previous and new prices in local currency, the exchange rate and the MRR of the customer before and after in USD), `mrr_movements` (one message per event with `customer_id`, `country`, `segment`, `event_time`, `mrr_delta_usd` and `movement_type`: `new`, `expansion`, `contraction` or `churn`) and the real-time metrics. A price change in the database applies to the later events and keeps the old price in the earlier ones, with no restart.
- **Metrics:** MRR (total, by country and by plan), active customers, ARPA, MRR movements in windows of 10 seconds, NRR (current MRR of the customers of the initial base divided by the MRR of the initial base at reset), customer churn (customers of the initial base that cancelled divided by 100,000) and Quick Ratio ((new + expansion) divided by (contraction + churn), accumulated since the start). They must show in the dashboard at most 5 seconds after the event, and the dashboard is fed from the output streams of Flink, never from stored data.
- **Interface:** one URL protected with user and password and four sections. Control: Iniciar, Pausar and Reiniciar, the speed selector, the buttons "Pico de churn en México" and "Campaña de upgrades en Colombia" (60 seconds, 80 % of the events of that country), a form to change the price of a plan in a country, and "Simular caída de Flink" (stops the job and recovers it automatically). Pipeline: events per second of each of the 3 streams, Flink lag and end-to-end latency, job state, and total events received and duplicates discarded. Metrics: the 7 metrics with live charts, and the MRR by country and by plan. Verification: every `mrr_movements` message is stored in a database, and with the system paused the section shows the MRR of the dashboard, the MRR computed by summing what was stored and the difference.
- **Acceptance scenario:** the platform is operated through its web interface alone, in this order: reset (100,000 customers and the initial MRR), start (the 3 streams move and the metrics change), 3,000 events per second for 5 minutes (the lag of Flink does not grow), churn spike in Mexico (the MRR of Mexico falls and the NRR drops in less than 5 seconds), upgrade campaign in Colombia (the expansion MRR rises), price change (the next purchases of that plan bring the new MRR), Flink failure (the job recovers by itself and the metrics continue without jumps), pause (the difference in Verification is 0.00) and reset (everything returns to the exact initial state). If the URL is not available or the start does not work, the scenario fails.
- **Deliverables:** the URL with user and password, access to this repository with its real commit history, and `DECISIONES.md` (at most 2 pages: the architecture diagram, how duplicates, late events, the previous plan of the customer and the price change are solved, three proposals of the AI that were rejected and why, and how it would go to production on AWS and Confluent Cloud for 10 times the volume, with its estimated monthly cost). The design is then presented in a live session of 45 minutes, in which a change is requested and made on the spot.

The requirements are ambiguous in places. The agent does not resolve an ambiguity on its own: it raises it, the user decides, and the decision goes into `DECISIONES.md`. The agent may suggest when a decision is ready to be written there.

Ambiguities resolved so far:

- **Currency of the Dominican Republic:** the requirements give USD, which makes no sense next to an exchange rate to USD. The prices of the Dominican Republic are in its local currency, the Dominican peso (DOP).
- **Out-of-order events against coherence:** the requirements ask for coherent events and for 3 % of them to arrive late. A late event must not break the coherence of a customer, so Flink corrects the movements when it arrives (see the out-of-order bullet below).
- **MRR of the customer before an event:** it is what the customer was paying, not the current price of the old plan.
- **Reactivation:** there is none. A purchase is always a new customer, with a new id, so it is always a `new` movement, and a customer that cancelled never comes back. This is chosen for simplicity, not because the business forbids it.
- **Plans at the extremes:** the plans are ordered by price (Emprendedor, Pyme, Pro, Plus). An upgrade goes one step up and a downgrade one step down. Nobody upgrades from Plus or downgrades from Emprendedor, because the generator only draws customers that can make the change. The single step is chosen for simplicity: in a real subscription a customer can jump several plans.

`DECISIONES.md` already says that the interface shows the active customers of the country next to the scenario button and warns when the scenario is limited, and that Flink fills its state from `customers_initial`. Neither exists yet: verify both statements when the dashboard and the Flink job are built, and fix the text if the implementation differs.

Ambiguities still open, to be raised with the user when their element is planned:

- **Late event and price change:** which price applies to an event that happened before a price change but arrives after it.
- **Dashboard and Verification:** the dashboard is never fed from stored data, while Verification stores every movement. Verification is a separate consumer of `mrr_movements` that the dashboard does not read.

## Stack decisions made so far

- **Platform:** one AWS virtual machine that runs every component as a container with Docker Compose. The requirements allow it, and the Schema Registry has to be a container anyway (see the Flink bullet), so mixing managed services with containers would add network and permissions work for little gain. Amazon MSK and Amazon Managed Service for Apache Flink are only the answer to the production question in `DECISIONES.md`. Confluent Cloud is not used because it is not needed: the requirements mention it only for that same question.
- **Early check, passed:** the virtual machine (`m7i.xlarge`, 4 vCPU and 16 GiB) was measured with a temporary load producer (later replaced by the generator) and the smoke job at 3,000 events per second for 5 minutes. The producer sent 900,000 events at exactly 3,000 per second. The lag of the smoke job stayed between 0 and 5,641 events (1.9 seconds of load, which matches the 2-second checkpoint interval at which Flink commits the offsets) and did not grow, and it was 0 at the end. Flink used 7 to 8 % of a core, Kafka 8 to 31 % and the producer 7 %, the load average was about 0.5 and the memory 3.2 of 15.7 GiB. A single virtual machine holds the baseline, so the managed services are not needed. The smoke job is stateless, so the measure is repeated with the real job.
- **Flink:** the job is written in Python (PyFlink 2.3). Every image of the project uses Python 3.12, so the code runs on the same version everywhere: PyFlink 2.3 supports Python 3.9 to 3.12, and Managed Service for Apache Flink 2.3 also runs 3.12. The Flink Table API reads Avro with a Confluent-compatible Schema Registry, so the registry runs as a container. AWS Glue Schema Registry was not used because it has no PyFlink support that could be verified.
- **Flink and Avro, verified with the smoke job:** the Flink Avro format derives the schema from the table, so the generator topics are the only ones with an `.avsc` as source of truth. Flink does not derive an Avro schema for `TIMESTAMP_LTZ`, so every time column in Flink is `TIMESTAMP(3)` and its value is UTC. The message key is written with a physical column (`kafka_key STRING`) declared as `key.fields`, `'key.format' = 'raw'` and `'value.fields-include' = 'EXCEPT_KEY'`, so the value keeps its own `customer_id`. The transactional sink needs `'sink.delivery-guarantee' = 'exactly-once'`, a `'sink.transactional-id-prefix'` and `'properties.transaction.timeout.ms'` below the broker maximum (15 minutes), and the consumers read with `read_committed`.
- **One platform, one Docker Compose definition:** `infrastructure/compose/docker-compose.yml` defines Kafka, Schema Registry, Flink and PostgreSQL. `.docker/docker-compose.yml` is the development container, and it includes the platform with `include`, so what runs in VS Code is what the virtual machine runs. The development container reaches the platform by service name (`kafka:9092`, `schema-registry:8081`, `flink-jobmanager:8081`, `postgres:5432`), and Kafka has a single internal listener. The development container sets `KAFKA_BOOTSTRAP_SERVERS`, `SCHEMA_REGISTRY_URL`, `FLINK_REST_URL` and `DATABASE_URL`, and the tests read them. The tests use the PostgreSQL of the platform. The platform images are built for `linux/amd64`, because PyFlink has no Linux packages for arm64.
- **Virtual machine:** x86_64, Amazon Linux 2023 with Docker, reached with Session Manager (no SSH keys, no inbound rules until the deployment element). The AMI id is pinned in `infrastructure/serverless/platform/serverless.yml`, because a dynamic reference to the public SSM parameter would replace the instance and its disk each time AWS publishes a new image. The code reaches the instance with `infrastructure/scripts/deploy.sh`, run by the user: it builds a `git archive` of `HEAD` limited to the files the platform runs (`infrastructure/compose`, `flink`, `python` and `scripts`, `src`, and the two smoke job files of `tests/platform`, about 14 KB), uploads it to the private S3 bucket of the stack and starts the platform with SSM Run Command, so no session on the instance is needed. The script refuses to run with uncommitted changes in those paths. When a new service is added to the platform, its files are added to the `PATHS` of the script.
- **Cost budget:** the `budgets` stack, independent from `platform` because the budget belongs to the whole account and must survive a removal of the platform, has a monthly budget of 150 USD (`custom.budget.limit`), under the credit of 160 USD, with `IncludeCredit: false`. With the default (`true`) the credits make the net cost zero, so the budget would never fire; with `false` it counts the gross usage, which is what consumes the credit. It sends an email to `ALERTS_EMAIL` (in `.envs/aws.env`) at 50, 80 and 100 % of the actual cost and at 100 % of the forecast. The forecast alerts need about 5 weeks of usage history, so the actual ones are the reliable ones. There is no automatic stop of the instance: the user chose only alerts, because a stop would take the platform down. The cost data of AWS Budgets refreshes a few times a day, so it is not an exact limit. The budget was the initiative of the user, not of the agent, and it is deployed and verified: it already reports the gross spend of the account. The environment variables are read when the development container is created, so a new one in `aws.env` needs a rebuild or an `export` for the deployment command.
- **Generator memory:** the customers are numbers (`C000123` is customer 123) kept in compact arrays, about 12 bytes per customer created (measured with `tracemalloc`; the first version, one Python object per customer, took 124 bytes and a base of 38 MB, now 1.2 MB). At 3,000 events per second the container uses 13 to 16 % of a core and about 42 MiB, with no growth visible in 60 seconds. The estimated growth is about 38 MB per hour at the maximum rate and 13 MB per hour at the default rate (about 1.5 GB in 5 days at the default rate without ever pressing "Reiniciar", which discards the state). **There is no memory limit on purpose:** a limit would restart the container and leave the generator silently out of sync with Flink. The state of the customers is only in memory, so after the container restarts the generator starts paused with the initial customers, and the user must press "Reiniciar" first, because the state of Flink would otherwise differ.
- **Generator measure on the virtual machine, before the compact memory** (`m7i.xlarge`, with Kafka and the smoke job running at the same time, 3,000 events per second for 5 minutes): 1,013,800 events in 338 seconds (2,999 per second), with 1.00 % duplicates and 2.98 % late events. The lag of the smoke job stayed between 1,097 and 5,804 events with no trend and was 0 fifteen seconds after the load. The generator used 10 to 13 % of a core and its memory grew about 6.6 MiB per minute, Kafka used 7 to 11 % of a core with two spikes of 234 % and 87 %, and the machine used 3.2 to 3.4 of 15.7 GiB. The spikes of Kafka would saturate a machine of 2 vCPU, which is one more reason to keep `m7i.xlarge`, as the user decided.
- **Container notes:** the `cp-schema-registry` image has no `curl`, so its health check uses `bash` and `/dev/tcp`. Kafka does not create topics on its own, `topics-init` does. The PostgreSQL 19 image keeps its data under `/var/lib/postgresql`, which is where the volume is mounted. Flink writes its state copies to the `flink-checkpoints` volume.
- **Smoke job:** the services `smoke-topic` and `smoke-job` of the platform, `tests/platform/flink_smoke_job.py`, `tests/platform/submit_smoke_job.sh` and `tests/platform/test_stack_smoke.py` are scaffolding of the environment element. The platform submits the job when it starts, and only if it is not already running. The topic `smoke_out` keeps one hour of messages, like the others, because the smoke job writes every event of the generator and the default of seven days would fill the disk. They are removed when the real Flink job and its tests exist. The tests of `tests/platform` and `tests/db` wait up to 3 minutes for the platform to be ready, because the development container opens before Kafka and Flink finish starting, and the smoke test sends a warm-up batch before it measures the latency, because the first events after a start are slow.
- **Generator:** a separate service of the platform Docker Compose, with its own container, controlled by the backend through an internal HTTP API. It starts paused, so the platform does not emit events when the virtual machine is switched on. It keeps in memory the plan of every customer, so it only emits possible events (nobody cancels twice). The 100,000 initial customers come from a fixed seed: 45,000 in Mexico, 35,000 in Colombia and 20,000 in the Dominican Republic, 25 % in each plan and 70 % `pyme` and 30 % `contador`, and the events follow those proportions. A purchase is a new customer (its country is drawn by the same weights), upgrades and downgrades move one step, and 1 % of the events are repeated and 3 % are delayed up to 30 seconds with their original `event_time`. The scenarios are limited by the customers that exist (see the ambiguity of the scenarios).
- **Messages:** Avro, with the schemas in the Schema Registry. The key of every message is `customer_id`, so the events of a customer go to the same partition in order. The topics are `membership_events`, `membership_events_enriched`, `mrr_movements`, `metrics` (the real-time metrics that feed the dashboard) and `customers_initial` (the initial customers).
- **Movement windows:** the 10-second windows of the movements use the event time, not the arrival time, so a movement is counted where it happened. A late event corrects the window it belongs to. How the current window shows partial results within 5 seconds, and how the dashboard receives the corrections, is decided in the Flink element.
- **Out-of-order events of a customer:** Flink processes every event on arrival, keeps a short history of the recent events of each customer, and when a late event arrives it puts it in order and corrects the movements already emitted. A correction is a message with the same movement type as the movement it fixes and the delta that fixes it, so the sums by type (the Quick Ratio, for example) stay right. A field tells the corrections apart when the messages are counted. The exact design is decided in the plan of the Flink element.
- **Duplicates:** Flink keeps the `event_id` values of the recent events of each customer, in the same history used for the out-of-order events, for about 2 minutes. The maximum gap between a duplicate and its original is 30 seconds, the maximum delay in the requirements, and the limit is valid because the generator is ours. A repeated `event_id` is discarded and counted.
- **Prices:** Flink reloads the `plans` and `fx_rates` tables from PostgreSQL every second and keeps them in memory, so a price change applies to later events with no restart. The MRR of a customer before an event is what the customer was paying (kept in the state of the customer), not the current price of the old plan.
- **Failure recovery:** Flink saves its state every 1 to 2 seconds and recovers from the last copy. The output topics are written with Kafka transactions (exactly once), so a recovery does not repeat messages, at the cost of a delay of up to one checkpoint interval, which must fit in the 5 seconds. If the measured delay does not fit, `mrr_movements` and `membership_events_enriched` fall back to repeated messages that the consumers ignore. The Kafka sink configuration is verified against the documentation in the plan of the Flink element. The state of Flink grows with every new customer and by default it lives in memory, so the plan of the Flink element must use the RocksDB state backend, which keeps it on disk.
- **Money:** exact decimals everywhere (`Decimal` in Python, `NUMERIC` in PostgreSQL, `DECIMAL` in Flink, the Avro `decimal` type in the messages), never `float`. The only rounding is the conversion of a local price to USD. The exchange rates are fixed, with no way to change them from the interface.
- **Initial customers:** the 100,000 customers are built once, from a fixed seed, by the generator, which publishes them to the topic `customers_initial`. Flink consumes that topic to fill its state. Flink does not build the list on its own, so there is a single source of truth.
- **Reset:** "Reiniciar" stops the generator, stops the Flink job, deletes its saved state, clears the topics and the stored movements, publishes the initial customers again and starts the job from scratch, so the initial state is exact by construction. The dashboard pauses for a few seconds while the job starts, and that time is measured.
- **Infrastructure:** deployed with the Serverless Framework, which creates the virtual machine in the default VPC of the account and can also deploy Lambda functions if the design needs them. The region is `us-east-1` and the stage is `dev`.

## How the pieces connect

The architecture diagram is drawn from this section, so every line says whether the connection exists. Update it in the same change that builds or decides a piece.

Built and verified:

- `topics-init` creates the topics of `topics.yml` in Kafka, then exits.
- The Schema Registry stores its schemas in Kafka and serves the Avro schemas to producers and to Flink.
- PostgreSQL loads `schema.sql` and `seed.sql` the first time it starts.
- Flink (a JobManager and a TaskManager, with its state copies in a volume) reads `membership_events` through the Schema Registry and writes with Kafka transactions. Today the only job is the smoke job, which `smoke-job` submits to the JobManager and which writes `smoke_out`.
- The `generator` service writes `membership_events` (Avro, keyed by `customer_id`) and `customers_initial`. It starts paused, and it is controlled through an HTTP API on `generator:8090`, not published outside Docker: `GET /status`, `POST /start`, `/pause`, `/rate`, `/scenario` and `/reset`. The status reports the active customers per country, whether a scenario is limited and the counters of emitted, late and duplicated events. The backend, once it exists, calls this API and shows the limited scenarios in the interface.
- The development container reaches Kafka, the Schema Registry, Flink, PostgreSQL and the generator by service name, and runs the tests against them.
- The user runs `deploy.sh` and `measure_capacity.sh` from the development container: they upload the code to S3 and start or sample the platform on the instance with SSM Run Command.

Decided, not built:

- The Flink job reads `membership_events` and `customers_initial`, reloads `plans` and `fx_rates` from PostgreSQL every second, and writes `membership_events_enriched`, `mrr_movements` and `metrics` with Kafka transactions.
- The backend controls the generator (HTTP), the Flink job (submit and cancel), PostgreSQL (price change and seed on reset) and the Kafka topics (clear on reset), and bridges the output topics to the browser.
- Verification is a separate consumer of `mrr_movements` that stores every message.

Not decided yet:

- How the backend submits a PyFlink job (the Flink CLI needs a client with PyFlink, which is x86_64).
- How the browser receives the live data from the backend (WebSocket or server-sent events).
- Where Verification stores the movements.
- The authentication of the interface.

## Work plan

The solution is built in 10 elements, in this order. Each one is discussed with the user, planned in plan mode, approved, implemented and verified. The elements that carry the most risk (the environment and the Flink job) were discussed first, and the rest are discussed when their turn comes.

1. **Data contracts:** the topics, the Avro schemas and the PostgreSQL tables (`plans` and `fx_rates`). Built and verified.
2. **Execution environment:** the Docker Compose platform, its smoke test and the Serverless Framework project of the virtual machine. The local stack is built and verified, and the tests pass. The virtual machine is written and validated (`serverless package`, `cfn-lint`), it is deployed and measured (see the early check).
3. **Event generator:** the emitter with an adjustable rate, the event mix, the duplicates, the delays and the initial customers. Built and verified.
4. **Flink job:** deduplication, previous plan, price change, enrichment, movements and recovery. Discussed and decided. The plan is pending.
5. **Flink metrics:** the 7 metrics and the `metrics` topic. Not discussed yet.
6. **Control backend:** the buttons, the scenarios, the price change form, the Flink failure and the bridge from the topics to the browser. Not discussed yet.
7. **Dashboard:** the four sections, protected with user and password. It must warn the evaluator when a scenario is limited by the customers that exist (the active customers of the country next to the scenario button). Not discussed yet.
8. **Verification:** the store of `mrr_movements` and the difference, which must be 0.00. Not discussed yet.
9. **Deployment and access:** the public URL, the authentication, the restart of the containers and a backup image of the machine. Not discussed yet.
10. **`DECISIONES.md`:** the final document, written with the user.

Checks still pending:

- The virtual machine with the real Flink job, the backend and the dashboard, measured by the user with `infrastructure/scripts/measure_capacity.sh`. The script starts the generator at the requested rate through its API (`generator_api.sh`, with SSM Run Command), samples the lag of the smoke job and the use of the machine every 30 seconds with `sample_capacity.sh`, and pauses the generator at the end, also when the script is interrupted. Both helper scripts are shipped to the instance by `deploy.sh`. The user decided to keep `m7i.xlarge`, because of the spikes of Kafka and because the real job is heavier, so this measure only confirms that it holds; the instance size is changed only if it does not.
- The time that the Flink job takes to start after a reset.
- The delay of the Kafka transactional sink was measured on the Mac under emulation with a checkpoint every 2 seconds: 0.4 to 2 seconds once the job is warm, and 4 to 6 seconds for the first events after a cold start. It is measured again on the virtual machine and with the real job.

## How to work in this repository

Nothing from this project is installed directly on the host. Everything (the `aws` CLI, Python, Node, formatting and linting) runs inside the Docker container defined in `.docker/docker-compose.yml`, through the development container at the repository root.

- **Never run `docker compose -f .docker/docker-compose.yml up` for the whole project.** It recreates the development container and detaches the VS Code session of the user. Start only the service that is needed (`up -d smoke-job`, for example), and leave the rebuild of the development container to the user. From the host, always use `-f .docker/docker-compose.yml` for the project: `-f infrastructure/compose/docker-compose.yml` is a different Docker Compose project that publishes the same ports, and it is only for the virtual machine.
- **The agent does not edit `.claude/settings.json`,** its own permissions, unless the user explicitly authorizes the change.
- **The agent does not run commands that change state** in AWS or in the remote repository: deployments, creating, updating or deleting stacks or resources, writes to a deployed database, `git push` and anything else that writes. It gives the command and the user runs it.
- **Read-only commands are fine:** `serverless print` and `serverless package`, `aws ... describe-*`, `get-*` and `list-*`, `cfn-lint`, formatting checks, and `git` commands that only read.
- **One element is built at a time, step by step.** Each element is planned first, the user reviews and approves the plan, and then it is implemented and verified. Nothing is implemented in a rush or ahead of what the user asked for.
- **Every plan is checked against the requirements.** Before presenting the plan of an element, the agent rereads the requirements document (a PDF that is not in the repository: it is in the Downloads folder of the user, as `~/Downloads/Prueba_*.pdf`, and the agent reads it without asking) and compares it with what has been decided, so that every requirement is covered. The plan includes a short table: requirement, and where the plan covers it. If the file is not found, the agent asks the user for its path.
- **Every element ships with its tests, and every test must prove something.** A test that only restates a value of a configuration file cannot fail for a real reason, so it is not written. Unit and integration tests prove that the element works, and they run with `docker exec SaasSubscriptions sh -c 'cd /app && python -m pytest'`. The integration tests use the platform that the development container starts.
- **Decisions are not set in stone.** What is decided while planning an element can change during the plan mode or the implementation, if the agent or the user finds a better way. The agent proposes the change and the user approves it.
- **The user must understand and be able to defend every piece,** because the design is presented in a live session in which a change is made on the spot. Prefer simple designs and explain what each piece does and why it is there.
- **`DECISIONES.md` and `CLAUDE.md` are edited with the user.** The agent suggests when a decision or a preference should be written there, and writes it once the user agrees. It does not fill `DECISIONES.md` with decisions on its own.
- **`DECISIONES.md` is written concise but not stingy while the solution is built.** The limit of 2 pages is applied when the final version is assembled, and the text is condensed then. The text may describe pieces that do not exist yet, because they are the plan, and the agent keeps a note of what must be verified once they exist.
- **`CLAUDE.md` is the single record of the user's preferences,** so the project can be continued from another computer. Preferences, settings and recommendations go here, not only in the agent's memory.
- **Raise the cost and operation safeguards without being asked.** The user had to ask for the cost budget, which the agent never proposed. When a design adds something that bills by the hour or grows without limit (an instance, a disk, logs, a topic), the agent says what it costs and how it is controlled (a budget, stopping the instance, rotation, retention) in the plan, before the user has to ask.
- **Give honest opinions.** When the user changes their mind, the agent says whether new facts justify changing its recommendation or whether it is only agreeing. It also says what it underestimated in the option it ends up recommending.
- **Rejected proposals are recorded.** `DECISIONES.md` must list three proposals of the AI that the user rejected, with the reason. When the user rejects or overrides a proposal of the agent for a technical reason, the agent suggests adding it to that section.
- **The agent talks to the user in Spanish,** with every accent, and keeps code identifiers in English.
- **The user is an expert in AWS serverless and application development, not in Kafka or Flink.** Explain a streaming concept with a short example, one at a time, and give a recommendation with its trade-offs so the user can decide.
- **The checks run in the container:** `docker exec -w /app SaasSubscriptions npm run lint`. Do not run `npm` or `npx` on the host.
- **Do not over-document.** Write only the documentation that someone needs, and do not repeat in a document what a file already says (a table that copies a configuration file, for example), because the copy goes stale. `CLAUDE.md` is for the agent and the READMEs are for people: do not put agent instructions in a README, and do not copy into a README what is already in `CLAUDE.md` or `DECISIONES.md`.
- **Keep the answers short and simple.** Explain in a few plain sentences, without long lists, so the user can follow the thread. Expand only when asked.
- **The repository stays generic.** No company is named in any file: the repository is a generic case that the user plans to reuse to teach data engineering.
- **Commits are made only when the user asks for them.** See the commit convention below.
- **Verify every claim about AWS, Flink, Kafka or any library against its official documentation** before writing it into code or documentation. Do not answer from memory.

## Repository structure

- `.docker/`: the multi-stage `Dockerfile` (`img-base`, then `img-dev`), `docker-compose.yml`, and the `git.sh`, `aws.sh` and `entrypoint.sh` scripts that the development container runs on creation.
- Root configuration: `package.json` (the `format`, `format:check`, `lint` and `spell` scripts), `pyproject.toml` (yapf and pylint), `.prettierrc.json`, `.markdownlint.json`, `cspell.json`, `.gitattributes`, `.devcontainer.json` and `.claude/settings.json` (the commands that the agent may run without asking).
- `.envs/`: git-ignored credentials, copied from the `*.example` files.
- `src/`: the source code of the solution. `src/contracts/` has the Avro schemas, `topics.yml` and the specification of the messages (its `README.md`), `src/db/` has the PostgreSQL schema and seed, and `src/common/` has the code shared by the components (`kafka_topics.py` creates the topics), and `src/generator/` is the event generator (`population.py`, `engine.py`, `emitter.py`, `publisher.py`, `api.py` and `main.py`).
- `infrastructure/`: `compose/` (the platform), `flink/` and `python/` (its images), `scripts/` (the deploy and capacity scripts) and `serverless/` (the Serverless Framework stacks: `platform`, the virtual machine, and `budgets`, the cost budget).
- `tests/`: the unit and integration tests, in one folder per element (`tests/contracts/`, `tests/db/`, `tests/generator/`, `tests/platform/`). The tests of `tests/platform` need the platform up; it submits the smoke job by itself.

The folders of each element of the solution are added as the element is planned.

## Infrastructure as code

Serverless Framework, CLI only, no Serverless Dashboard: no `org:` or `app:` keys in any `serverless.yml`. `SERVERLESS_ACCESS_KEY` in `.envs/sls.env` is only for CLI licensing. The `serverless-deployment-bucket` plugin is not used.

`serverless.yml` stays short and includes one CloudFormation file per kind of resource (`iam.yml`, `functions.yml` and so on). The roles are written explicitly, with permissions scoped to the ARNs of the stack.

Each stack lives in `infrastructure/serverless/<stack>/` and follows these conventions:

- `serverless.yml` with `frameworkVersion` (caret), `configValidationMode: error`, `stackName: ${env:DEPLOY_APP}-${self:service}`, `provider.stage: dev` and `provider.region` fixed, and one `resources` entry per file (`s3.yml`, `iam.yml`, `ec2.yml` and so on). The `@serverless/safeguards-plugin` is not used; its recommendations are rules of this file: the region and the stage are the ones fixed in `serverless.yml`, the framework version is pinned, and IAM statements never use a wildcard action or resource when an ARN is known.
- `custom.servicePrefix: ${env:DEPLOY_APP}-${self:service}`, used to name the resources explicitly (`RoleName`, `GroupName` and so on), and bucket names that end with the account id.
- A `parameters.yml` that publishes the ids and ARNs of the stack as SSM parameters named `/${AWS::StackName}/<Name>`, which the commands and later stacks read instead of the CloudFormation outputs.
- The short syntax `!Ref`, `!Sub`, `!GetAtt`, AWS managed policies where they fit plus explicit inline policies scoped to the ARNs, and the default VPC of the account left implicit (no `VpcId` or `SubnetId`), so no VPC variables are needed.

## Dependencies and versions

- Install a dependency from its official registry (PyPI, npm), never from a Git repository at a commit, and pin the version of the libraries that the code depends on.
- Python libraries are pinned in `.docker/Dockerfile` (development container) and in `infrastructure/python/Dockerfile` (tools of the platform), and the Flink image pins PyFlink by version and its two connectors by version and SHA-1 checksum.
- Use the current version of a service or a library, unless the documentation shows a reason against it.
- Read the `requires-python` of a package and the versions it publishes before saying that it does not work with the Python of the image.

## Formatting

`npm run format` runs Prettier (JSON, YAML and Markdown) and `yapf` (Python, configured in `pyproject.toml`). `npm run format:check` checks without writing. `npm run lint` runs `pylint` over every Python file, with the same `pyproject.toml`.

`npm run spell` runs cspell on Markdown, Python, SQL and YAML. Every word it reports that is correct (a service name, an identifier) goes into `words` in `cspell.json`, in alphabetical order (ignoring case) and lowercase, so the editor and the command agree. Run it before each commit and leave it with zero issues. Misspelled words are fixed in the text, not added to the dictionary.

## Conventions

- Windows compatibility matters. `.gitattributes` forces LF line endings on every text file and `.devcontainer.json` strips any CR from `.docker/*.sh` on creation. Keep both working when adding new file types or scripts.
- Code, identifiers and the documentation of the repository are written in English. `DECISIONES.md` is written in Spanish, because its readers are Spanish-speaking.
- Code and YAML carry no comments that justify a design decision or explain what was left out. The reasons go in `DECISIONES.md`.
- READMEs are written for any reader on any machine: they carry no note that is specific to the machine of the author, such as the chip of the Mac. Technical reasons that belong to the design (the x86_64 virtual machine, for example) go in `DECISIONES.md`.
- The README is professional project documentation, not an academic guide: no step-by-step exercises, no "expected" results and no reference to `CLAUDE.md`. Its structure is Summary (what the project is and its repository structure), Setup (development container, environment variables, tests, dependencies, deployment, remove) and Glossary. The project has a single subproject, so there is one README at the root, and `src/contracts/README.md` is the exception, as reference for the messages. Deployment is described by what each stack creates, with a command block only where the step is not standard. Operational notes for the agent (measurements, one-off commands) go in this file, not in the README.

## Commit convention

Base: Conventional Commits, with types like `feat`, `fix`, `refactor`, `chore`, `docs` and `test`, in the imperative mood and with no trailing period.

Each line of the message is a bullet `* <type>: <description>` (with a literal `*` at the start), one line per distinct change, even if several land in the same commit. There is no separate body and no additional explanation below the bullets. Example:

```text
* chore: add the development container and its Docker files
* chore: add Prettier, yapf and markdownlint configuration
* docs: add the CLAUDE.md and the changelog
```

When a commit touches several things, reflect each one in its own bullet. If the changes are very different in nature, make several separate commits.

**Never add Claude co-authorship, or any line that attributes the commit to Claude, to commits or pull request descriptions in this repository.**

## Changelog convention

`CHANGELOG.md` follows Keep a Changelog, with dates as `dd/mm/yyyy`. Every entry describes something finished, because the work is merged once: an incomplete piece (a skeleton of a document, a configuration that will change) is listed only when it is complete. It lists the final state of each release under `### Added`, `### Changed`, `### Fixed` or `### Removed`, and not the fixes made along the way before something shipped. The work in progress goes under `## [Unreleased]`, with no version and no date. It becomes a `## [x.x.x] - dd/mm/yyyy` release only when the user closes the working branch. Update the changelog in the same change that adds a feature.
