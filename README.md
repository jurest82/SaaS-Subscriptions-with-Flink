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

The platform runs as containers: Apache Kafka, Confluent Schema Registry, Apache Flink, PostgreSQL, the event generator, the verifier and the backend. [`infrastructure/compose/docker-compose.yml`](infrastructure/compose/docker-compose.yml) defines them, and the development container starts them with the rest of the project, so what runs in Visual Studio Code is what the virtual machine runs.

The `topics-init` service creates the Kafka topics and PostgreSQL loads the plans and the exchange rates the first time it starts. The `flink-job` service submits the Flink job, which enriches every event with the previous plan and the price in force, discards the duplicates, corrects the late events and writes the MRR movements and the metrics, and submits it again if it stops. The `generator` service emits the membership events and the 100,000 initial customers, and starts paused: an internal HTTP API starts, pauses and resets it, changes its rate and launches its scenarios. The `backend` service serves the web interface: it asks for a user and a password (a login page and a signed cookie), controls the generator, the price table and the Flink job, restarts the platform to its initial state, and sends the live metrics to the browser with server-sent events. The interface is a single page with the four sections: Control, Pipeline, Metrics and Verification. The `verifier` service stores every message of `mrr_movements` in PostgreSQL, so that Verification can compare the MRR of the dashboard with the sum of what was stored. The topics, the Avro schemas and the tables are described in the [data contracts](src/contracts/README.md). In AWS the containers run on one EC2 instance, created by a Serverless Framework stack (see [Deployment](#deployment)).

### Repository structure

- **`.docker/`**: the Dockerfile, the Docker Compose file and the scripts that the development container runs on creation.
- **`.envs/`**: the environment files with the credentials, which Git ignores. Each one has an `.example` file.
- **`infrastructure/`**: the Docker Compose file of the platform, its Docker images, the deployment and capacity scripts, and the Serverless Framework stacks: the virtual machine in AWS, its public access through CloudFront and the cost budget.
- **`src/`**: the source code. `src/contracts/` has the data contracts, `src/db/` has the PostgreSQL schema and seed, `src/generator/` is the event generator, `src/flink_job/` is the Flink job, `src/verifier/` is the verifier, `src/backend/` is the backend (with the web interface in `src/backend/static/`) and `src/common/` has the code shared by the components.
- **`docs/`**: the architecture diagram, `architecture.svg`, drawn by `architecture.py` (`python docs/architecture.py`) from the logos in `icons/`.
- **`tests/`**: the unit and integration tests.
- **`DECISIONES.md`**: the design decisions of the project.

---

## Setup

### Development container

These steps are tailored to work with Visual Studio Code, but you are free to choose a different IDE and make the necessary adjustments to the setup.

1. Install the `ms-vscode-remote.remote-containers` extension. If you don't know how to do that, follow these steps: <https://code.visualstudio.com/docs/editor/extension-gallery#_install-an-extension>
2. Open this project's folder in Visual Studio Code. The extension will detect the container configuration and will ask you if you want to reopen the project in the container. Accept.

Docker needs at least 16 GB of memory: the platform runs Kafka, Flink with six Python workers and PostgreSQL, and with less memory the restarts of the Flink job freeze or lose processes.

### Environment variables

In the `.envs` folder, create the env files with the variables described in the [Glossary](#glossary). Each one has an `.example` file to copy. `app.env` is optional: without it the backend accepts the user `demo` with the password `demo`, which is only for development.

### Tests

The unit and integration tests run with `pytest` inside the development container, which starts the platform with the rest of the services:

```bash
python -m pytest
```

That runs the quick tests, in about two minutes. The slow ones stop the Flink job or restart the whole platform, and run with `--runslow`; the whole run then takes about ten minutes:

```bash
python -m pytest --runslow
```

The tests of the logic of the web interface run with Node:

```bash
npm run test:js
```

### Dependencies

An `IAM` user with permissions to create the resources of the stack must exist, and its credentials must be configured in `.envs/aws.env`. The account needs a default VPC.

### Deployment

You can deploy the `Cloud Formation Stack` using `Serverless Framework` syntax: <https://www.serverless.com/framework/docs/providers/aws/cli-reference/deploy/>

Each stack lives under its own folder in `infrastructure/serverless` and is deployed independently (`cd infrastructure/serverless/<stack> && serverless deploy`).

The `platform` stack creates:

- An x86_64 EC2 instance in the default VPC of the account, running Amazon Linux 2023 with Docker, with its root volume defined by a launch template.
- An IAM role for AWS Systems Manager, which lets the instance read the code package and receive commands.
- A security group whose only inbound rule is TCP 8080 from CloudFront (the AWS managed prefix list `com.amazonaws.global.cloudfront.origin-facing`).
- An Elastic IP associated with the instance, so its address survives a stop and a start.
- A private S3 bucket for the code package.
- SSM parameters with the instance id, the bucket name and the Elastic IP: `/saas-subscriptions-platform/InstanceId`, `/saas-subscriptions-platform/CodeBucketName` and `/saas-subscriptions-platform/ElasticIp`. The instance reads the application credentials from the SecureString parameters under `/saas-subscriptions-platform/app/`.

The `access` stack creates the CloudFront distribution that serves the backend over HTTPS with its `*.cloudfront.net` certificate. It forwards every method and cookie, caches nothing and reaches the instance by the public DNS name of the Elastic IP, read from the `platform` stack. The traffic between CloudFront and the instance uses HTTP. Its domain is published as `/saas-subscriptions-access/DistributionDomain`. It is independent from `platform`, so removing it does not touch the instance.

The `budgets` stack creates a monthly cost budget for the account, which sends an email to `ALERTS_EMAIL` at 50, 80 and 100 % of the actual cost and at 100 % of the forecast. It is independent from `platform`, so removing the platform keeps the alerts.

Deployment order:

1. Deploy the `budgets` stack.
2. Deploy the `platform` stack.
3. Deploy the `access` stack. If the origin cannot be read from SSM, pass it with `serverless deploy --param originDomain=<public DNS name of the Elastic IP>`.
4. Run `infrastructure/scripts/app_credentials.sh` once, and again whenever the credentials change. It stores the user, the password and the cookie secret of `.envs/app.env` as SecureString parameters, and refuses the development credentials.
5. Run `infrastructure/scripts/deploy.sh`. It packages the files that the platform runs from the last commit (it refuses to run with uncommitted changes in them), uploads the package to the bucket, writes `app.env` on the instance from the SSM parameters and starts the platform with AWS Systems Manager Run Command, waiting until it ends. It stops if the credentials are not in SSM. Run it again to update the code: it restarts the backend and the verifier, a change of the Flink job takes effect with "Reiniciar" in the interface, and a change of the generator needs `docker restart SaasGenerator` on the instance and then "Reiniciar".
6. Optional: run `python infrastructure/scripts/acceptance.py <URL>` to run the nine steps of the acceptance scenario through the API of the interface. It changes the state of the platform; `--quick` shortens the load step and `--steps` runs only some steps.
7. Optional: run `infrastructure/scripts/measure_capacity.sh` to check the capacity of the instance. It starts the event generator at 3,000 events per second for 5 minutes, prints the lag of the Flink job and the use of the machine every 30 seconds, and summarizes the result at the end. `LOAD_RATE` and `LOAD_DURATION` change the load.

### Remove

You must use `Serverless Framework` remove command as primary option: <https://www.serverless.com/framework/docs/providers/aws/cli-reference/remove/>

The bucket of the `platform` stack must be empty before: `aws s3 rm s3://$BUCKET --recursive`. Remove the stacks in the inverse of the deployment order.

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
- `COOKIE_SECURE`: set it to `1` when the interface is served over HTTPS, so the browser sends the cookie only through it. `app_credentials.sh` stores it as `1` for the instance

### Serverless Framework deployment variables

- `instanceType` (`platform` stack): type of the EC2 instance, `m7i.2xlarge` by default. Set it with `serverless deploy --param instanceType=<type>`
- `originDomain` (`access` stack): public DNS name of the Elastic IP; by default it is read from the SSM parameter of the `platform` stack
