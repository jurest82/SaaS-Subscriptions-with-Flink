# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added

- Development container with Python, Node, the AWS CLI, the Serverless Framework, `cfn-lint`, pylint, yapf, pytest and the `diagrams` library, defined in `.docker/` and started from `.devcontainer.json`
- Formatting, linting and spelling configuration: Prettier, yapf, pylint, markdownlint and cspell
- Claude Code configuration: the `CLAUDE.md` with the rules to work in the repository and the commands that the agent may run without asking in `.claude/settings.json`
- Data contracts in `src/contracts/`: the Avro schemas, the Kafka topics and the specification of the messages
- PostgreSQL schema and seed of the `plans` and `fx_rates` tables in `src/db/`
- Unit and integration tests in `tests/`
- Platform in `infrastructure/compose/`: Apache Kafka, Confluent Schema Registry, Apache Flink with PyFlink and PostgreSQL as containers
- Serverless Framework `platform` stack in `infrastructure/serverless/` that creates the EC2 instance of the platform, its IAM role for Systems Manager, a security group without inbound rules and a private bucket for the code
- Serverless Framework `budgets` stack with a monthly cost budget of 150 USD that sends email alerts at 50, 80 and 100 % of the actual cost and at 100 % of the forecast
- `infrastructure/scripts/deploy.sh`, which packages `HEAD`, uploads it to the bucket and starts the platform on the instance with Systems Manager Run Command
- `infrastructure/scripts/measure_capacity.sh`, with its helpers `generator_api.sh` and `sample_capacity.sh`, which load the platform with the generator and report the lag and the use of the machine
- Event generator in `src/generator/`, a service of the platform with an HTTP control API: coherent events, duplicates, late events, the churn spike in Mexico and the upgrade campaign in Colombia, and the 100,000 initial customers
- Flink job in `src/flink_job/`, submitted by the `flink-job` service of the platform, which brings it back if it stops: it discards duplicates, keeps the previous plan of every customer, orders and corrects late events, applies the price in force at the time of each event and writes `membership_events_enriched` and `mrr_movements` with exactly-once Kafka transactions, with its state in RocksDB
- Trigger in PostgreSQL that moves `updated_at` when a plan changes
- Backend in `src/backend/`, a service of the platform with FastAPI: login page with a signed cookie, controls of the generator, the price form, the Flink failure, the restart of the whole platform to its initial state, and the state of the pipeline and the metrics sent to the browser with server-sent events
- Counters of the messages written and the time of the newest event in the metrics of the Flink job, for the rates and the latency of the pipeline
- The seven metrics in the Flink job (MRR in total, by country and by plan, active customers, ARPA, movements in windows of 10 seconds, NRR, customer churn and Quick Ratio), written every 500 milliseconds as rows to the topic `metrics`, with the counters of events received and duplicates discarded

- Web interface in `src/backend/static/`, a single page with Control, Pipeline, Metrics and Verification: a chart for each of the seven metrics, the variation of the MRR by country and plan, the rates and the state of the pipeline, a progress screen for "Reiniciar" and warnings when Flink recovers or a scenario runs out of customers
- Verifier in `src/verifier/`, a service of the platform that stores every message of `mrr_movements` in PostgreSQL and lets Verification compare the MRR of the dashboard with the sum of what was stored
- A watchdog in the TaskManager container that restarts it when the JobManager has had no TaskManager for a minute, because a stuck JVM is not restarted by Docker
- Quick tests by default and the slow ones, which restart the job or the platform, behind `--runslow`
- Automatic pause of the generator: after 30 minutes running without stopping the dashboard warns, with the options to continue another 30 minutes or to restart, and the generator pauses itself 3 minutes later if nobody decides, so a generator left running does not fill the disk
- Architecture diagram in `docs/`, drawn as SVG by `docs/architecture.py`
- `GET /api/verification` in the backend and a phase of "Reiniciar" that empties the stored movements
- Launch Template in the `platform` stack with the root volume of the instance (200 GB gp3, 3,000 IOPS and 500 MiB/s)
- The Flink job forgets a customer 2 minutes after it cancels, so its state grows with the active customers and not with every customer that ever existed

### Removed

- The smoke job of the environment, its Docker Compose services and its tests, replaced by the Flink job
