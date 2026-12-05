# alarm-to-ticket

A serverless, event-driven pipeline on AWS that turns monitoring alerts into **deduplicated, routed, self-closing tickets**, and opens a ticket when the monitoring itself goes quiet.

![ci](https://github.com/jaredvv/alarm-to-ticket/actions/workflows/ci.yml/badge.svg)

```mermaid
flowchart LR
  AM[Alertmanager] -- "webhook (bearer token)" --> API[API Gateway<br/>HTTP API]
  API --> IN[ingest λ]
  IN -- "one event per alert" --> BUS[(EventBridge bus<br/>+ 14-day archive)]
  IN -- "Watchdog heartbeats" --> DB[(DynamoDB)]
  BUS -- rule --> TK[ticketer λ]
  TK <--> DB
  TK --> GH[GitHub Issues]
  TK -. "8 retries, then" .-> DLQ[SQS DLQ] --> AL[CloudWatch alarm]
  SCH[schedule: every 5 min] --> HB[heartbeat λ]
  HB <--> DB
  HB -- "MonitoringHeartbeatMissing" --> BUS
```

## Why

An alert in a chat channel gets lost. A ticket has an owner, a history, and a status, but only if the automation behind it is trustworthy. This pipeline is built around the failure modes that make alert-to-ticket automation noisy or silent:

| Problem | How it's handled |
|---|---|
| Alertmanager re-sends a firing alert every `repeat_interval` | **Conditional write** in DynamoDB (`attribute_not_exists`) claims each alert fingerprint once; repeats only bump `occurrences` and `last_seen` |
| Two Lambdas see the same alert at the same moment | The same conditional write: only one claim wins |
| GitHub is down when an alert fires | The claim is released and the error re-raised, so **EventBridge retries** (8 times over 2 hours), then the event goes to a **dead-letter queue** with an alarm on it |
| A *resolved* arrives while the *firing* is still being processed | Raises `RetryLater`, so the resolve is retried until the ticket exists, then closes it |
| Nobody knows who owns an alert | **Routing rules** ([routing.json](src/alarm_to_ticket/routing.json)) map alert labels to ticket labels and assignees; severity maps to `sev1/2/3`; unmatched alerts get `needs-triage` |
| **The monitoring stack itself dies** and every alert goes silent | A **dead man's switch**: Alertmanager's always-firing `Watchdog` alert is recorded as a heartbeat; a scheduled check opens a critical ticket if it stops for 10 minutes and closes it when it comes back |
| A bug drops events | Every alert is kept in an **EventBridge archive** for 14 days and can be replayed |

## Lifecycle of one alert

1. `BgpSessionDown` fires → ingest checks the bearer token (constant-time compare) and puts the event on the bus.
2. The ticketer claims fingerprint `fp1` and opens **`[CRITICAL] leaf1 BGP neighbor 10.0.2.0 is not established`** with labels `alert`, `team:network`, `sev1`.
3. Alertmanager re-sends it 3 times → still one ticket, `occurrences: 4`.
4. The alert resolves → the ticketer comments "Resolved at …", closes the issue, and forgets the fingerprint, so if it fires again later it gets a fresh ticket.

## Tests

24 tests with `pytest` and [moto](https://github.com/getmoto/moto) (DynamoDB, EventBridge and Secrets Manager mocked in-process), no AWS account needed:

- ingest: auth rejection, malformed bodies, base64 bodies, batching past the PutEvents limit of 10, heartbeats recorded and not forwarded
- ticketer: open + routing, dedupe, resolve + close, re-fire after resolve, resolve racing open, GitHub failure releasing the claim
- heartbeat: fires once on silence, no repeats, resolves with the same fingerprint so the same ticket closes
- infrastructure: retry policy + DLQ, DLQ alarm, TTL + PITR on the table, POST-only throttled API, and that only the two functions that need the secret can read it

Writing these tests caught a real bug: `missing` is a DynamoDB reserved word, so the first version of the heartbeat update failed against the real API.

## Deploy

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements-dev.txt
pytest

npx aws-cdk deploy -c github_repo=<owner>/<repo>   # where tickets are opened
```

Then:

1. Put a GitHub token that can write issues on that repo (fine-grained, *Issues: read & write*) into the secret named in the `SecretArn` output, under `github_token`. The `webhook_token` is generated for you.
2. Point Alertmanager at the `WebhookUrl` output:

```yaml
receivers:
  - name: tickets
    webhook_configs:
      - url: https://<api-id>.execute-api.<region>.amazonaws.com/alerts
        http_config:
          authorization:
            credentials: <webhook_token from the secret>
```

3. Add a `Watchdog` alert (`expr: vector(1)`) to Prometheus to turn on the dead man's switch.

At lab volumes this costs a few cents a month: Lambda, HTTP API, EventBridge and on-demand DynamoDB all scale to zero, and the secret is $0.40/month.

Works with [gnmi-telemetry-lab](https://github.com/jaredvv/gnmi-telemetry-lab), whose Alertmanager can point straight at this webhook.

## License

MIT
