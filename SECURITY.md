# Security

This project is a personal engineering lab. The maintainer does not operate any deployment of it, and reports are read by one person in their spare time, so there is no response-time guarantee. Reports are still welcome.

## Reporting a vulnerability

Use GitHub's private vulnerability reporting: open the **Security** tab of this repository and choose **Report a vulnerability**. Please do not open a public issue for something exploitable.

Include the commit you tested, what an attacker can do and the steps to reproduce it.

## Known by design

These are documented limits, not vulnerabilities:

- `/health/live` and `/health/ready` are not authenticated, and `/metrics` is open unless `METRICS_TOKEN` is set. Keep the control plane port on a private network.
- Workers sign their messages only for projects that have issued a worker key. Messages from the control plane to workers are not signed, so isolation between projects on a shared broker still depends on broker permissions.
- `infra/docker/compose.yaml` starts PostgreSQL and RabbitMQ with default development credentials. It is meant for local use.

The full list is in the [README](README.md#known-limits).
