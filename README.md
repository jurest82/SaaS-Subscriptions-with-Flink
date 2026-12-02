# README

- [README](#readme)
  - [Summary](#summary)
    - [Platform](#platform)
    - [Repository structure](#repository-structure)
  - [Setup](#setup)
    - [Development container](#development-container)
    - [Environment variables](#environment-variables)
    - [Tests](#tests)
    - [Dependencies](#dependencies)
    - [Deployment](#deployment)
    - [Remove](#remove)
  - [Glossary](#glossary)
    - [AWS environment variables: `.envs/aws.env`](#aws-environment-variables-envsawsenv)
    - [Serverless Framework environment variables: `.envs/sls.env`](#serverless-framework-environment-variables-envsslsenv)
    - [Application environment variables: `.envs/app.env`](#application-environment-variables-envsappenv)
    - [Serverless Framework deployment variables](#serverless-framework-deployment-variables)

---

## Summary

`SaaS Subscriptions with Flink` is a platform that simulates the memberships of a large SaaS. A generator emits membership events (purchases, upgrades, downgrades and cancellations) to Apache Kafka, Apache Flink processes them in real time, and a live dashboard shows the business metrics: MRR, active customers, ARPA, MRR movements, NRR, customer churn and Quick Ratio.

The design decisions of the project are in [DECISIONES.md](DECISIONES.md).

### Platform

The platform runs as containers: Apache Kafka, Confluent Schema Registry, Apache Flink, PostgreSQL, the event generator and the backend. [`infrastructure/compose/docker-compose.yml`](infrastructure/compose/docker-compose.yml) defines them, and the development container starts them with the rest of the project, so what runs in Visual Studio Code is what the virtual machine runs.

The `topics-init` service creates the Kafka topics and PostgreSQL loads the plans and the exchange rates the first time it starts. The `flink-job` service submits the Flink job, which enriches every event with the previous plan and the price in force, discards the duplicates, corrects the late events and writes the MRR movements, and submits it again if it stops. The `generator` service emits the membership events and the 100,000 initial customers, and starts paused: an internal HTTP API starts, pauses and resets it, changes its rate and launches its scenarios. The `backend` service serves the web interface: it asks for a user and a password (a login page and a signed cookie), controls the generator, the price table and the Flink job, restarts the platform to its initial state, and sends the live metrics to the browser with server-sent events. The topics, the Avro schemas and the tables are described in the [data contracts](src/contracts/README.md). In AWS the containers run on one EC2 instance, created by a Serverless Framework stack (see [Deployment](#deployment)).

### Repository structure

- **`.docker/`**: the Dockerfile, the Docker Compose file and the scripts that the development container runs on creation.
- **`.envs/`**: the environment files with the credentials, which Git ignores. Each one has an `.example` file.
- **`infrastructure/`**: the Docker Compose file of the platform, its Docker images, the deployment and capacity scripts, and the Serverless Framework stacks: the virtual machine in AWS and the cost budget.
- **`src/`**: the source code. `src/contracts/` has the data contracts, `src/db/` has the PostgreSQL schema and seed, `src/generator/` is the event generator, `src/flink_job/` is the Flink job, `src/backend/` is the backend and `src/common/` has the code shared by the components.
- **`tests/`**: the unit and integration tests.
- **`DECISIONES.md`**: the design decisions of the project.

---

## Setup

### Development container

These steps are tailored to work with Visual Studio Code, but you are free to choose a different IDE and make the necessary adjustments to the setup.

1. Install the `ms-vscode-remote.remote-containers` extension. If you don't know how to do that, follow these steps: <https://code.visualstudio.com/docs/editor/extension-gallery#_install-an-extension>
2. Open this project's folder in Visual Studio Code. The extension will detect the container configuration and will ask you if you want to reopen the project in the container. Accept.

### Environment variables

In the `.envs` folder, create the env files with the variables described [here](#glossary). Each one has an `.example` file to copy. `app.env` is optional: without it the backend accepts the user `demo` with the password `demo`, which is only for development.

### Tests

The unit and integration tests run with `pytest` inside the development container, which starts the platform with the rest of the services:

```bash
python -m pytest
```

### Dependencies

An `IAM` user with permissions to create the resources of the stack must exist, and its credentials must be configured in `.envs/aws.env`. The account needs a default VPC.

### Deployment

You can deploy the `Cloud Formation Stack` using `Serverless Framework` syntax: <https://www.serverless.com/framework/docs/providers/aws/cli-reference/deploy/>

Each stack lives under its own folder in `infrastructure/serverless` and is deployed independently (`cd infrastructure/serverless/<stack> && serverless deploy`).

The `platform` stack creates:

- An x86_64 EC2 instance in the default VPC of the account, running Amazon Linux 2023 with Docker.
- An IAM role for AWS Systems Manager, which lets the instance read the code package and receive commands.
- A security group without inbound rules.
- A private S3 bucket for the code package.
- SSM parameters with the instance id and the bucket name: `/saas-subscriptions-platform/InstanceId` and `/saas-subscriptions-platform/CodeBucketName`.

The `budgets` stack creates a monthly cost budget for the account, which sends an email to `ALERTS_EMAIL` at 50, 80 and 100 % of the actual cost and at 100 % of the forecast. It is independent from `platform`, so removing the platform keeps the alerts.

Deployment order:

1. Deploy the `budgets` stack.
2. Deploy the `platform` stack.
3. Run `infrastructure/scripts/deploy.sh`. It packages the files that the platform runs, uploads the package to the bucket and starts the platform on the instance with AWS Systems Manager Run Command, waiting until it ends. Run it again to update the code.
4. Optional: run `infrastructure/scripts/measure_capacity.sh` to check the capacity of the instance. It starts the event generator at 3,000 events per second for 5 minutes, prints the lag of the Flink job and the use of the machine every 30 seconds, and summarizes the result at the end. `LOAD_RATE` and `LOAD_DURATION` change the load.

### Remove

You must use `Serverless Framework` remove command as primary option: <https://www.serverless.com/framework/docs/providers/aws/cli-reference/remove/>

The bucket of the `platform` stack must be empty before: `aws s3 rm s3://$BUCKET --recursive`. The recommended remove order is the inverse of the deployment order. If `remove` command fails for whatever reason, you'll need to investigate the reason using `AWS Console` at your browser, solve the issue and then re-attempt the `remove` command.

---

## Glossary

### AWS environment variables: `.envs/aws.env`

- `AWS_ACCESS_KEY_ID`: _Access Key_ used to deploy the CloudFormation stacks to AWS. The owner of the _Access Key_ needs sufficient IAM permissions to perform the deployment.
- `AWS_SECRET_ACCESS_KEY`: _Secret Access Key_ that matches the _Access Key_
- `AWS_DEFAULT_REGION`: Region where you intend to deploy the stacks
- `AWS_DEFAULT_OUTPUT`: Default response format for AWS CLI commands
- `ALERTS_EMAIL`: Email address that receives the alerts of the cost budget

### Serverless Framework environment variables: `.envs/sls.env`

- `SERVERLESS_ACCESS_KEY`: Serverless _Secret API Key_, used by the Serverless Framework CLI for licensing

### Application environment variables: `.envs/app.env`

- `APP_USER`: user that the web interface accepts
- `APP_PASSWORD`: password that the web interface accepts
- `APP_SECRET`: secret that signs the session cookie. If it is empty, a random one is generated each time the backend starts and the sessions end with it
- `COOKIE_SECURE`: set it to `1` when the interface is served over HTTPS, so the browser sends the cookie only through it

### Serverless Framework deployment variables

- `instanceType`: type of the EC2 instance, `m7i.2xlarge` by default. Set it with `serverless deploy --param instanceType=<type>`
- Other deployment options can be set through CLI command. More info [here](https://www.serverless.com/framework/docs/providers/aws/cli-reference/deploy/)
