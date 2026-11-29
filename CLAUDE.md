# CLAUDE.md: SaaS Subscriptions with Flink

Instructions for an AI agent working in this repository. Human-facing documentation is in `README.md` and `DECISIONES.md`.

## What this repository is

The solution to a technical challenge for a Data Lead role: a platform, published at a URL, that simulates the memberships of a large SaaS, processes the membership events in real time with Apache Flink and shows the business metrics in a live dashboard. The statement is a PDF that is not part of the repository, so this section summarizes what the solution must do.

- **Mandatory components:** Apache Kafka with Schema Registry, Apache Flink, a MySQL or PostgreSQL database for plans and exchange rates, and a web interface. Containers or managed services are both allowed; one virtual machine with containers is enough.
- **Database:** `plans` (4 plans, Emprendedor, Pyme, Pro and Plus, with a monthly price in local currency for 3 countries: Colombia, Mexico and the Dominican Republic) and `fx_rates` (one rate per currency to USD).
- **Initial state:** pressing "Reiniciar" loads 100,000 active customers spread over the 3 countries and the 4 plans. The load is always identical.
- **Generator:** pressing "Iniciar" emits events to the topic `membership_events` with the fields `event_id`, `event_time`, `customer_id`, `country`, `segment` (`pyme` or `contador`), `event_type` (`purchase`, `upgrade`, `downgrade` or `churn`) and `plan_id` (the new plan, empty in `churn`). The default rate is 1,000 events per second, adjustable from 100 to 3,000. The mix is 30 % `purchase`, 30 % `upgrade`, 25 % `downgrade` and 15 % `churn`. The events are coherent (nobody upgrades without being a customer or cancels twice). The event does not carry the previous plan of the customer, so Flink must know it. 1 % of the events arrive duplicated with the same `event_id`, and 3 % arrive out of order with up to 30 seconds of delay.
- **Flink outputs:** `membership_events_enriched` (each event once, with the previous plan, the previous and new prices in local currency, the exchange rate and the MRR of the customer before and after in USD), `mrr_movements` (one message per event with `customer_id`, `country`, `segment`, `event_time`, `mrr_delta_usd` and `movement_type`: `new`, `expansion`, `contraction` or `churn`) and the real-time metrics. A price change in the database applies to the later events and keeps the old price in the earlier ones, with no restart.
- **Metrics:** MRR (total, by country and by plan), active customers, ARPA, MRR movements in windows of 10 seconds, NRR (current MRR of the customers of the initial base divided by the MRR of the initial base at reset), customer churn (customers of the initial base that cancelled divided by 100,000) and Quick Ratio ((new + expansion) divided by (contraction + churn), accumulated since the start). They must show in the dashboard at most 5 seconds after the event, and the dashboard is fed from the output streams of Flink, never from stored data.
- **Interface:** one URL protected with user and password and four sections. Control: Iniciar, Pausar and Reiniciar, the speed selector, the buttons "Pico de churn en México" and "Campaña de upgrades en Colombia" (60 seconds, 80 % of the events of that country), a form to change the price of a plan in a country, and "Simular caída de Flink" (stops the job and recovers it automatically). Pipeline: events per second of each of the 3 streams, Flink lag and end-to-end latency, job state, and total events received and duplicates discarded. Metrics: the 7 metrics with live charts, and the MRR by country and by plan. Verification: every `mrr_movements` message is stored in a database, and with the system paused the section shows the MRR of the dashboard, the MRR computed by summing what was stored and the difference.
- **Evaluation script:** reset (100,000 customers and the initial MRR), start (the 3 streams move and the metrics change), 3,000 events per second for 5 minutes (the lag of Flink does not grow), churn spike in Mexico (the MRR of Mexico falls and the NRR drops in less than 5 seconds), upgrade campaign in Colombia (the expansion MRR rises), price change (the next purchases of that plan bring the new MRR), Flink failure (the job recovers by itself and the metrics continue without jumps), pause (the difference in Verification is 0.00) and reset (everything returns to the exact initial state). If the URL is not available or the start does not work, the challenge is not passed.
- **Deliverables:** the URL with user and password, access to this repository with its real commit history, and `DECISIONES.md` (at most 2 pages: the architecture diagram, how duplicates, late events, the previous plan of the customer and the price change are solved, three proposals of the AI that were rejected and why, and how it would go to production on AWS and Confluent Cloud for 10 times the volume, with its estimated monthly cost). A call of 45 minutes follows, in which the design is explained and a change requested at that moment is made live.

The statement is ambiguous in places. The agent does not resolve an ambiguity on its own: it raises it, the user decides, and the decision goes into `DECISIONES.md` when the user asks for it. An example is the currency of the Dominican Republic, which the statement gives as USD and is probably an error.

## Stack decisions made so far

- The platform runs on AWS, with managed services where they fit. Confluent Cloud is not used.
- The Flink job is written in Python (PyFlink).
- The infrastructure is deployed with the Serverless Framework, which can also deploy Lambda functions if the design needs them.

## How to work in this repository

Nothing from this project is installed directly on the host. Everything (the `aws` CLI, Python, Node, formatting and linting) runs inside the Docker container defined in `.docker/docker-compose.yml`, through the development container at the repository root.

- **The agent does not run commands that change state** in AWS or in the remote repository: deployments, creating, updating or deleting stacks or resources, writes to a deployed database, `git push` and anything else that writes. It gives the command and the user runs it.
- **Read-only commands are fine:** `serverless print` and `serverless package`, `aws ... describe-*`, `get-*` and `list-*`, `cfn-lint`, formatting checks, and `git` commands that only read.
- **One element is built at a time, step by step.** Each element is planned first, the user reviews and approves the plan, and then it is implemented and verified. Nothing is implemented in a rush or ahead of what the user asked for.
- **The user must understand and be able to defend every piece,** because the evaluation includes a call in which the design is explained and changed live. Prefer simple designs and explain what each piece does and why it is there.
- **`DECISIONES.md` is written only when the user asks for it.** The agent does not fill it with decisions on its own.
- **Commits are made only when the user asks for them.** See the commit convention below.
- **Verify every claim about AWS, Flink, Kafka or any library against its official documentation** before writing it into code or documentation. Do not answer from memory.

## Repository structure

- `.docker/`: the multi-stage `Dockerfile` (`img-base`, then `img-dev`), `docker-compose.yml`, and the `git.sh`, `aws.sh` and `entrypoint.sh` scripts that the development container runs on creation.
- Root configuration: `package.json` (the `format`, `format:check` and `spell` scripts), `pyproject.toml` (yapf and pylint), `.prettierrc.json`, `.markdownlint.json`, `cspell.json`, `.gitattributes`, `.devcontainer.json` and `.claude/settings.json` (the commands that the agent may run without asking).
- `.envs/`: git-ignored credentials, copied from the `*.example` files.

The folders of each element of the solution are added as the element is planned.

## Infrastructure as code

Serverless Framework, CLI only, no Serverless Dashboard: no `org:` or `app:` keys in any `serverless.yml`. `SERVERLESS_ACCESS_KEY` in `.envs/sls.env` is only for CLI licensing. The `serverless-deployment-bucket` plugin is not used.

`serverless.yml` stays short and includes one CloudFormation file per kind of resource (`iam.yml`, `functions.yml` and so on). The roles are written explicitly, with permissions scoped to the ARNs of the stack.

## Dependencies and versions

- Install a dependency from its official registry (PyPI, npm), never from a Git repository at a commit, and pin the version of the libraries that the code depends on.
- Use the current version of a service or a library, unless the documentation shows a reason against it.
- Read the `requires-python` of a package and the versions it publishes before saying that it does not work with the Python of the image.

## Formatting

`npm run format` runs Prettier (JSON, YAML and Markdown) and `yapf` (Python, configured in `pyproject.toml`). `npm run format:check` checks without writing. `pylint` uses the same `pyproject.toml`.

`npm run spell` runs cspell on Markdown, Python, SQL and YAML. Every word it reports that is correct (a service name, an identifier) goes into `words` in `cspell.json`, in alphabetical order (ignoring case) and lowercase, so the editor and the command agree. Run it before each commit and leave it with zero issues. Misspelled words are fixed in the text, not added to the dictionary.

## Conventions

- Windows compatibility matters. `.gitattributes` forces LF line endings on every text file and `.devcontainer.json` strips any CR from `.docker/*.sh` on creation. Keep both working when adding new file types or scripts.
- Code, identifiers and the documentation of the repository are written in English. `DECISIONES.md` is written in Spanish, because it is a deliverable for Spanish-speaking evaluators.
- Code and YAML carry no comments that justify a design decision or explain what was left out. The reasons go in `DECISIONES.md`.
- `README.md` files are professional project documentation, not an academic guide: they do not carry step-by-step exercises or "expected" results, and they never reference `CLAUDE.md`.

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

`CHANGELOG.md` follows Keep a Changelog, with dates as `dd/mm/yyyy`. It lists the final state of each release under `### Added`, `### Changed`, `### Fixed` or `### Removed`, and not the fixes made along the way before something shipped. The work in progress goes under `## [Unreleased]`, with no version and no date. It becomes a `## [x.x.x] - dd/mm/yyyy` release only when the user closes the working branch. Update the changelog in the same change that adds a feature.
