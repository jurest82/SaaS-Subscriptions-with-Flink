# README

- [README](#readme)
  - [Summary](#summary)
    - [Repository structure](#repository-structure)
  - [Setup](#setup)
    - [Development container](#development-container)
    - [Environment variables](#environment-variables)
  - [Tests](#tests)
  - [Glossary](#glossary)
    - [AWS environment variables: `.envs/aws.env`](#aws-environment-variables-envsawsenv)
    - [Serverless Framework environment variables: `.envs/sls.env`](#serverless-framework-environment-variables-envsslsenv)

---

## Summary

`SaaS Subscriptions with Flink` is a platform that simulates the memberships of a large SaaS. A generator emits membership events (purchases, upgrades, downgrades and cancellations) to Apache Kafka, Apache Flink processes them in real time, and a live dashboard shows the business metrics: MRR, active customers, ARPA, MRR movements, NRR, customer churn and Quick Ratio.

The design decisions of the project are in [DECISIONES.md](DECISIONES.md).

### Repository structure

- **`.docker/`**: the Dockerfile, the Docker Compose file and the scripts that the development container runs on creation.
- **`.envs/`**: the environment files with the credentials, which Git ignores. Each one has an `.example` file.
- **`src/`**: the source code. `src/contracts/` has the data contracts (see its [README](src/contracts/README.md)) and `src/db/` has the PostgreSQL schema and seed.
- **`tests/`**: the unit and integration tests.
- **`DECISIONES.md`**: the design decisions of the project.

---

## Setup

### Development container

These steps are tailored to work with Visual Studio Code, but you are free to choose a different IDE and make the necessary adjustments to the setup.

1. Install the `ms-vscode-remote.remote-containers` extension. If you don't know how to do that, follow these steps: <https://code.visualstudio.com/docs/editor/extension-gallery#_install-an-extension>
2. Open this project's folder in Visual Studio Code. The extension will detect the container configuration and will ask you if you want to reopen the project in the container. Accept.

### Environment variables

In the `.envs` folder, create the env files with the variables described [here](#glossary). Each one has an `.example` file to copy.

---

## Tests

The unit and integration tests run with `pytest` inside the development container. The integration tests use the `postgres` service of [`.docker/docker-compose.yml`](.docker/docker-compose.yml), which the development container starts together with the rest of the services.

```bash
python -m pytest
```

The tests read the connection from the `DATABASE_URL` environment variable, which the Docker Compose file sets for the development container.

---

## Glossary

### AWS environment variables: `.envs/aws.env`

- `AWS_ACCESS_KEY_ID`: _Access Key_ used to deploy the CloudFormation stacks to AWS. The owner of the _Access Key_ needs sufficient IAM permissions to perform the deployment.
- `AWS_SECRET_ACCESS_KEY`: _Secret Access Key_ that matches the _Access Key_
- `AWS_DEFAULT_REGION`: Region where you intend to deploy the stacks
- `AWS_DEFAULT_OUTPUT`: Default response format for AWS CLI commands

### Serverless Framework environment variables: `.envs/sls.env`

- `SERVERLESS_ACCESS_KEY`: Serverless _Secret API Key_, used by the Serverless Framework CLI for licensing
