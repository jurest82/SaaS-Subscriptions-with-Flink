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
- Serverless Framework project in `infrastructure/` that creates the EC2 instance of the platform
- Event generator in `src/generator/`, a service of the platform with an HTTP control API: coherent events, duplicates, late events, the churn spike in Mexico and the upgrade campaign in Colombia, and the 100,000 initial customers
