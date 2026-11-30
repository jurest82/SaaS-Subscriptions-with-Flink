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
    - [Serverless Framework deployment variables](#serverless-framework-deployment-variables)

---

## Summary

`SaaS Subscriptions with Flink` is a platform that simulates the memberships of a large SaaS. A generator emits membership events (purchases, upgrades, downgrades and cancellations) to Apache Kafka, Apache Flink processes them in real time, and a live dashboard shows the business metrics: MRR, active customers, ARPA, MRR movements, NRR, customer churn and Quick Ratio.

The design decisions of the project are in [DECISIONES.md](DECISIONES.md).

### Platform

The platform runs as containers: Apache Kafka, Confluent Schema Registry, Apache Flink and PostgreSQL. [`infrastructure/compose/docker-compose.yml`](infrastructure/compose/docker-compose.yml) defines them, and the development container starts them with the rest of the project, so what runs in Visual Studio Code is what the virtual machine runs.

The `topics-init` service creates the Kafka topics and PostgreSQL loads the plans and the exchange rates the first time it starts. The topics, the Avro schemas and the tables are described in the [data contracts](src/contracts/README.md). In AWS the containers run on one EC2 instance, created by a Serverless Framework stack (see [Deployment](#deployment)).

### Repository structure

- **`.docker/`**: the Dockerfile, the Docker Compose file and the scripts that the development container runs on creation.
- **`.envs/`**: the environment files with the credentials, which Git ignores. Each one has an `.example` file.
- **`infrastructure/`**: the Docker Compose file of the platform, its Docker images and the Serverless Framework stack that creates the virtual machine in AWS.
- **`src/`**: the source code. `src/contracts/` has the data contracts and `src/db/` has the PostgreSQL schema and seed.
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

### Tests

The unit and integration tests run with `pytest` inside the development container, which starts the platform with the rest of the services:

```bash
python -m pytest
```

### Dependencies

An `IAM` user with permissions to create the resources of the stack must exist, and its credentials must be configured in `.envs/aws.env`. The account needs a default VPC.

### Deployment

You can deploy the `Cloud Formation Stack` using `Serverless Framework` syntax: <https://www.serverless.com/framework/docs/providers/aws/cli-reference/deploy/>

The stack lives in `infrastructure/serverless/platform` and is deployed with `cd infrastructure/serverless/platform && serverless deploy`. It creates:

- An x86_64 EC2 instance in the default VPC of the account, running Amazon Linux 2023 with Docker.
- An IAM role for AWS Systems Manager Session Manager, which also lets the instance read the code package.
- A security group without inbound rules.
- A private S3 bucket for the code package.
- SSM parameters with the instance id and the bucket name: `/saas-subscriptions-platform/InstanceId` and `/saas-subscriptions-platform/CodeBucketName`.

Once the stack is deployed, the code reaches the instance through the bucket. Only the files the platform runs are packaged, not the tests, the documents or the stack itself:

```bash
BUCKET=$(aws ssm get-parameter --name /saas-subscriptions-platform/CodeBucketName --query Parameter.Value --output text)
git archive --format=tar.gz -o /tmp/platform.tar.gz HEAD infrastructure/compose infrastructure/flink infrastructure/python infrastructure/scripts src tests/platform/flink_smoke_job.py tests/platform/submit_smoke_job.sh
aws s3 cp /tmp/platform.tar.gz s3://$BUCKET/platform.tar.gz
```

Open a session on the instance from the EC2 console (Connect, Session Manager) and start the platform:

```bash
sudo -i
cd /opt/platform
aws s3 cp s3://<bucket>/platform.tar.gz . && tar xzf platform.tar.gz
docker compose -f infrastructure/compose/docker-compose.yml up -d --build
```

### Remove

You must use `Serverless Framework` remove command as primary option: <https://www.serverless.com/framework/docs/providers/aws/cli-reference/remove/>

The bucket of the stack must be empty before: `aws s3 rm s3://$BUCKET --recursive`. If `remove` command fails for whatever reason, you'll need to investigate the reason using `AWS Console` at your browser, solve the issue and then re-attempt the `remove` command.

---

## Glossary

### AWS environment variables: `.envs/aws.env`

- `AWS_ACCESS_KEY_ID`: _Access Key_ used to deploy the CloudFormation stacks to AWS. The owner of the _Access Key_ needs sufficient IAM permissions to perform the deployment.
- `AWS_SECRET_ACCESS_KEY`: _Secret Access Key_ that matches the _Access Key_
- `AWS_DEFAULT_REGION`: Region where you intend to deploy the stacks
- `AWS_DEFAULT_OUTPUT`: Default response format for AWS CLI commands

### Serverless Framework environment variables: `.envs/sls.env`

- `SERVERLESS_ACCESS_KEY`: Serverless _Secret API Key_, used by the Serverless Framework CLI for licensing

### Serverless Framework deployment variables

- `instanceType`: type of the EC2 instance, `m7i.xlarge` by default. Set it with `serverless deploy --param instanceType=<type>`
- Other deployment options can be set through CLI command. More info [here](https://www.serverless.com/framework/docs/providers/aws/cli-reference/deploy/)
