# alarm-to-ticket

A serverless, event-driven pipeline on AWS that turns monitoring alerts into **one ticket per actual problem**: deduplicated, held until they're real, folded into the upstream failure that caused them, quiet during planned maintenance, and closed on their own once things have been healthy for a while. It also opens a ticket when the monitoring itself goes silent.

![ci](https://github.com/jaredvv/alarm-to-ticket/actions/workflows/ci.yml/badge.svg)

On a recorded 2-hour incident stream (a branch firewall failure, a hub power feed loss, a flapping access switch, a branch core upgrade), the naive approach opens **37 tickets**. This engine opens **5**:

```text
$ python -m alarm_to_ticket.replay examples/storm.jsonl --topology examples/topology.yml
145 alert notifications (109 firing) across 16 alerts

  baseline (v1: open on fire, close on resolve):  37 tickets
  engine (holds, folding, maintenance):           5 tickets  (86% fewer)

  what the engine did instead of opening tickets:
    absorbed during open hold   8
    folded into a parent        17
    suppressed by maintenance   10
    re-fired onto same ticket   2

  tickets opened:
    #1 [SEV1] br1-fw: DeviceDown  (closed, 3 folded in)
    #2 [SEV2] hub-access-3: DeviceDown  (closed, 6 folded in)
    #3 [SEV2] br1-core: DeviceDown  (closed, 4 folded in)
    #4 [SEV2] hub-power-a: PowerFeedLost  (closed, 4 folded in)
    #5 [SEV3] hub-oob-lte: CircuitDown  (open)
```

The stream is synthetic ([examples/make_storm.py](examples/make_storm.py), deterministic) and the topology is fictional, but the replay runs the exact engine code that runs in Lambda, and CI checks these numbers on every push.

## Architecture

```mermaid
flowchart LR
  AM[Alertmanager] -- "webhook (bearer token)" --> API[API Gateway<br/>HTTP API]
  OPS[operator] -- "/suppressions" --> API
  API -- "POST /alerts" --> IN[ingest λ]
  API --> MW[maintenance λ]
  IN -- "one event per alert" --> BUS[(EventBridge bus<br/>+ 14-day archive)]
  IN -- "Watchdog heartbeats" --> DB[(DynamoDB)]
  BUS -- rule --> TK[ticketer λ]
  TK <--> DB
  MW <--> DB
  SW[sweeper λ<br/>every minute] <--> DB
  TK --> GH[GitHub Issues]
  SW --> GH
  TK -. "8 retries, then" .-> DLQ[SQS DLQ] --> AL[CloudWatch alarm]
  HBS[every 5 min] --> HB[heartbeat λ] -- "MonitoringHeartbeatMissing" --> BUS
```

All of the decisions live in one pure state machine, [engine.py](src/alarm_to_ticket/engine.py). It takes alerts and the current time as inputs, and its outputs are calls on a ticket system. The Lambdas, the replay harness and the tests all drive that same code.

## Lifecycle

```mermaid
stateDiagram-v2
  [*] --> pending: fires
  pending --> [*]: resolves within open hold (absorbed)
  pending --> open: open hold passes
  pending --> folded: upstream node already has a ticket
  [*] --> suppressed: fires inside a maintenance window
  suppressed --> [*]: resolves inside the window
  suppressed --> open: window ends, still firing
  open --> resolving: resolves
  resolving --> open: fires again (flap +1)
  resolving --> [*]: quiet for close hold (ticket closed)
  folded --> [*]: resolves (comment on parent ticket)
  folded --> open: parent closes, this is still down
```

| Feature | What it does | Why |
|---|---|---|
| **Open hold** (120 s) | A new alert waits before it becomes a ticket | Blips that self-clear never page anyone, and alerts from one failure that arrive seconds apart are all present before anything is decided |
| **Close hold** (300 s) | A resolved alert keeps its ticket open a little longer | A link that bounces keeps **one** ticket with a comment per re-fire instead of a close/open storm; after 3 re-fires the ticket is labelled `flapping` |
| **Folding** | With a dependency topology, an alert whose node is down *because* an upstream node failed is added to that node's ticket as a comment | One firewall failure is one ticket, not one per VPN tunnel and AP behind it. The decision comes from [blast-radius](https://github.com/jaredvv/blast-radius) `explain()`, which understands redundancy (a switch with two uplinks isn't explained by losing one) |
| **Order independence** | Pending alerts are activated in topology order, and an alert waits if the node that would explain it is still in its own open hold | The child alert often arrives first. Without this, it gets its own ticket and the root cause gets folded into nothing |
| **Severity matrix** | Severity is the alert's own label, raised (never lowered) by the blast-radius weight of the failed node | A "minor" alert on a node that 100 users depend on is not minor. Rules are in [routing.json](src/alarm_to_ticket/routing.json) |
| **Maintenance windows** | `POST /suppressions` by labels, nodes, or nodes *plus everything downstream*, with a `dry_run` preview | Planned work shouldn't open tickets, but anything still broken when the window ends does get one. The covered node set is computed and frozen at creation, so a topology change mid-window can't silently widen it |
| **Linking** | When a root cause opens after a downstream ticket already exists, the downstream ticket gets a "Likely caused by #N" comment | Responders working the symptom find the cause |

### Correctness under concurrency

Every state change is a **versioned conditional write** in DynamoDB. Two Lambdas racing on one alert can't overwrite each other: the loser gets `Conflict` and EventBridge retries it against fresh state. The tricky case is the sweeper opening a ticket while the ticketer handles a repeat notification for the same alert. The ticket already exists by then, so the sweeper re-applies its change onto the fresh record instead of giving up (which would open a duplicate on the next sweep). If the alert resolved in that instant, the new ticket is closed with a note. Both paths are tested.

The sweeper runs with reserved concurrency 1, and an alarm fires if it stops running: a dead sweeper freezes every hold timer.

## Maintenance API

```bash
# Preview: what would a 45-minute window on br1-core and everything behind it cover?
curl -s -X POST "$API/suppressions" -H "Authorization: Bearer $TOKEN" -d '{
  "reason": "branch core switch firmware upgrade",
  "nodes": ["br1-core"], "include_downstream": true,
  "duration_minutes": 45, "dry_run": true }'
# -> {"dry_run": true, "covers_nodes": 5,
#     "suppression": {"covered": ["br1-access-1", "br1-access-2", "br1-aps", "br1-core", "br1-users"], ...}}

# Create it (same body without dry_run) -> 201; list active windows; end one early
curl -s "$API/suppressions" -H "Authorization: Bearer $TOKEN"
curl -s -X DELETE "$API/suppressions/<id>" -H "Authorization: Bearer $TOKEN"
```

Requests are validated: a reason is required, timestamps need a timezone, windows are capped at 7 days, node names must exist in the topology, and a window must be scoped by labels or nodes (it can't cover everything).

## Tests

92 tests with `pytest` and [moto](https://github.com/getmoto/moto), no AWS account needed:

- **engine** (30): holds, absorb, dedupe, close hold to the second, flapping, every folding order, unrelated nodes, alerts without a node, child promotion when the parent closes, linking, the severity matrix, maintenance scopes and expiry, and three concurrency interleavings
- **store**: the in-memory and DynamoDB stores run the *same* tests (create exclusivity, stale-write rejection, suppressions) so the replay results carry over to production
- **maintenance**: validation, dry-run, create/list/delete, auth
- **replay**: the exact numbers above
- ingest, heartbeat, GitHub client, Lambda entry points, and the CDK stack (five arm64 functions, exact API routes, sweeper single-flight and liveness alarm, secret access limited to the four functions that need it)

**Mutation testing.** `python scripts/mutation_check.py` plants 18 deliberate bugs one at a time (hold timers off by one, folding order ignored, stale writes accepted, impact lowering severity, ...) and checks that the tests catch each one. All 18 are caught; CI runs it on every push.

Bugs the replay caught before any test did: children activated before their still-pending root cause were ticketed separately, and after a maintenance window ended the backlog was activated in fingerprint order instead of topology order.

## Deploy

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements-dev.txt
pytest

npx aws-cdk deploy -c github_repo=<owner>/<repo> -c topology=path/to/topology.yml
```

The topology is optional: without it, there's no folding or impact-based severity, and maintenance windows match on labels only. Alerts are matched to topology nodes by their `node` label. The Lambda package is built with the local pip (or uv), pulling the arm64 PyYAML wheel, so no Docker is needed.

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

Before turning the engine on against real alerts, replay a day of your own alert history through it (same JSONL format as [examples/storm.jsonl](examples/storm.jsonl)) and compare against the baseline.

At lab volumes this costs a few cents a month: Lambda, HTTP API, EventBridge and on-demand DynamoDB all scale to zero, and the secret is $0.40/month. The one-minute sweeper is about 43,000 invocations a month, well inside the Lambda free tier.

Works with [gnmi-telemetry-lab](https://github.com/jaredvv/gnmi-telemetry-lab), whose Alertmanager can point straight at this webhook.

## License

MIT
