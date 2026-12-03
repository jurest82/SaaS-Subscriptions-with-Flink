# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [1.0.0] - 03/12/2026

### Added

- Development environment: a multi-stage Docker image and a dev container with Python, Node, the AWS CLI, the Serverless Framework and `cfn-lint`, formatting and linting (Prettier, yapf, pylint and markdownlint), spell checking with cspell, LF line endings on every platform, and the platform itself running next to it
- Platform as Docker Compose services, the same locally and in AWS: Apache Kafka 4.4 with Confluent Schema Registry, Apache Flink 2.3 with PyFlink, PostgreSQL, the event generator, the verifier and the backend
- Data contracts (`src/contracts/`): the Avro schemas, the Kafka topics and the tables, and the PostgreSQL schema and seed of the plans and the exchange rates (`src/db/`)
- Event generator (`src/generator/`): 100 to 3,000 coherent events per second with the mix of the requirements, 1 % duplicated and 3 % late by up to 30 seconds, the same 100,000 initial customers on every reset, the churn spike in Mexico and the upgrade campaign in Colombia, and an automatic pause after 30 minutes running without stopping
- Flink job (`src/flink_job/`): discards duplicates, keeps the previous plan of every customer, applies the price in force at the time of each event, corrects late events, and writes the enriched events, the MRR movements and the seven metrics with exactly-once Kafka transactions; it forgets a customer 2 minutes after it cancels, and it recovers by itself from its last checkpoint
- Web interface and backend (`src/backend/`): a single page behind a login with the four sections of the requirements (Control, Pipeline, Metrics with a live chart per metric, and Verification), fed by server-sent events from the Flink metrics, and a "Reiniciar" that returns the whole platform to its exact initial state
- Verifier (`src/verifier/`): stores every MRR movement in PostgreSQL, without duplicates or losses, so Verification can compare the MRR of the dashboard with the sum of what was stored
- AWS infrastructure with the Serverless Framework (`infrastructure/serverless/`): the `platform` stack (the EC2 instance, its launch template, an Elastic IP and a security group open only to CloudFront), the `access` stack (a CloudFront distribution with HTTPS) and the `budgets` stack (a monthly cost budget with email alerts)
- Operation scripts (`infrastructure/scripts/`): the deployment from the last commit, the credentials stored in AWS Systems Manager, the acceptance scenario run through the API, and a capacity measure at 3,000 events per second
- Tests (`tests/`): unit and integration tests of every component, the quick ones by default and the ones that restart Flink or the platform with `--runslow`, and tests of the logic of the interface with Node
- Documentation: the README, `DECISIONES.md` with the architecture diagram drawn by `docs/architecture.py`, and the `CLAUDE.md` with the rules for an AI agent working in the repository
