# alarm-to-ticket

A serverless, event-driven pipeline on AWS that turns monitoring alerts into **one ticket per actual problem**: deduplicated, held until they're real, folded into the upstream failure that caused them, quiet during planned maintenance, and closed on their own once things have been healthy for a while. It also opens a ticket when the monitoring itself goes silent.

![ci](https://github.com/jaredvv/alarm-to-ticket/actions/workflows/ci.yml/badge.svg)

On a 6½-hour synthetic incident stream (a branch firewall failure, a hub power feed loss, a flapping access switch, a branch core upgrade), the naive approach opens **37 tickets**. This engine opens **5**:

```text
$ alarm-replay examples/storm.jsonl --topology examples/topology.yml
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
  TK -. "2 retries, then" .-> DLQ[SQS DLQ] --> AL[CloudWatch alarm]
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
  pending --> suppressed: a window covers it by the time the hold ends
  [*] --> suppressed: fires inside a maintenance window
  suppressed --> [*]: resolves inside the window
  suppressed --> open: window ends, still firing
  open --> resolving: resolves
  resolving --> open: fires again (flap +1)
  resolving --> closing: quiet for close hold
  closing --> [*]: ticket closed
  folded --> [*]: resolves (comment on parent ticket)
  folded --> open: parent's ticket closes, this is still down
```

| Feature | What it does | Why |
|---|---|---|
| **Open hold** (120 s) | A new alert waits before it becomes a ticket | Blips that self-clear never page anyone, and alerts from one failure that arrive seconds apart are all present before anything is decided |
| **Close hold** (300 s) | A resolved alert keeps its ticket open a little longer | A link that bounces keeps **one** ticket with a comment per re-fire instead of a close/open storm; after 3 re-fires the ticket is labelled `flapping` |
| **Folding** | With a dependency topology, an alert whose node is down *because* an upstream node failed is added to that node's ticket as a comment | One firewall failure is one ticket, not one per VPN tunnel and AP behind it. The decision comes from [blast-radius](https://github.com/jaredvv/blast-radius) `explain()`, which understands redundancy (a switch with two uplinks isn't explained by losing one) |
| **Order independence** | Pending alerts are activated in topology order, and an alert waits if the node that would explain it is still in its own open hold | The child alert often arrives first. Without this, it gets its own ticket and the root cause gets folded into nothing |
| **Severity matrix** | Severity is the alert's own label, raised (never lowered) by the blast-radius weight of the failed node | A "minor" alert on a node that 100 users depend on is not minor. Rules are in [routing.json](src/alarm_to_ticket/routing.json) |
| **Maintenance windows** | `POST /suppressions` by labels, nodes, or nodes *plus everything downstream*, with a `dry_run` preview | Planned work shouldn't open tickets, but anything still broken when the window ends does get one. Windows are checked when an alert arrives *and* when it is about to become a ticket, so a window opened a minute into the work still covers it. The covered node set is computed and frozen at creation, so a topology change mid-window can't silently widen it |
| **Linking** | When a root cause opens after a downstream ticket already exists, the downstream ticket gets a "Likely caused by #N" comment | Responders working the symptom find the cause |

### Correctness and failure handling

- **No lost updates.** Every write *and delete* is conditional on the version that was read. Two Lambdas racing on one alert can't overwrite each other: the loser gets `Conflict` and retries against fresh state (a few times in-process, then via Lambda's retries).
- **No duplicate after opening.** When the sweeper opens a ticket while the ticketer is handling a repeat notification for the same alert, the ticket already exists, so the sweeper re-applies its change onto the fresh record instead of giving up. If the alert resolved in that instant, the new ticket is closed with a note.
- **No lost re-fires.** Closing is claimed first (`closing`), then GitHub is called, then the record is deleted. A re-fire that lands before the claim keeps the ticket open; one that lands during the close waits and then starts a new episode.
- **Out-of-order events.** A record follows the latest episode (Alertmanager's `startsAt`) it has seen: a re-fire moves it on, and a resolve redelivered from an earlier episode is ignored instead of closing the one still firing. When the record is deleted, a tombstone remembers when its last episode started (for a day), and never moves back to an earlier one. A firing for that episode that arrives late (a retry, or after its own resolve) is ignored instead of opening a ticket that would never close.
- **One bad ticket can't stop the rest.** The sweeper handles each record on its own. A failure (a GitHub outage, an issue someone deleted) is reported and retried next sweep while everything else carries on; the invocation then fails so the error alarm fires. An issue that was deleted (HTTP 404/410) is treated as gone, not retried forever.
- **Failed alerts are never silently dropped.** EventBridge invokes Lambda asynchronously: its own retry policy only covers *delivering* the event. A function error is retried twice by Lambda and then sent to the dead-letter queue, which is alarmed.
- **Sweeper liveness and time budget.** The sweeper runs one at a time, stops starting new work after 45 s (it has 120 s), and leaves the rest for the next minute, so it is never killed between opening a ticket and recording it. The "Likely caused by" links a new root-cause ticket posts are checked against the same budget: once it is spent, the remaining links are skipped and logged (they are best effort), rather than one root with many symptoms running the sweep into its timeout. An alarm fires if the sweeper stops running: a dead sweeper freezes every hold timer.
- **Dead man's switch survives its own outage.** The heartbeat check publishes the "monitoring is down" alert *before* recording that it did, so a failed publish is retried instead of forgotten.
- **Records don't expire under an open ticket.** The safety-net expiry is 30 days after the alert was last seen firing, and Alertmanager re-sends a firing alert every `repeat_interval`, so an alert that stays down for months keeps its one ticket. Only a record nothing has fired for in 30 days expires.
- **Comments are at-least-once.** A comment is posted before the state change it belongs to is saved, so if the save fails (or the function dies in between) the whole step is retried: never a lost update, at worst a repeated comment. When the sweeper opens or folds an alert, the common case (a repeat notification winning the race to save) is re-applied onto fresh state instead, so nothing is repeated.

## Maintenance API

```bash
# Preview: what would a 45-minute window on br1-core and everything behind it cover?
curl -s -X POST "$API/suppressions" -H "Authorization: Bearer $OPERATOR_TOKEN"   -H 'Content-Type: application/json' -d '{
  "reason": "branch core switch firmware upgrade",
  "nodes": ["br1-core"], "include_downstream": true,
  "duration_minutes": 45, "dry_run": true }'
# -> {"dry_run": true, "covers_nodes": 5,
#     "suppression": {"covered": ["br1-access-1", "br1-access-2", "br1-aps", "br1-core", "br1-users"], ...}}

# Create it (same body without dry_run) -> 201; list active windows; end one early
curl -s "$API/suppressions" -H "Authorization: Bearer $OPERATOR_TOKEN"
curl -s -X DELETE "$API/suppressions/<id>" -H "Authorization: Bearer $OPERATOR_TOKEN"
```

The maintenance API has **its own tokens** (the `OperatorSecretArn` output), separate from the Alertmanager webhook token, so the credential sitting in the Alertmanager config can't silence alerts. Add `"operators": {"alice": "<token>", ...}` to that secret to give each person their own; every window records `created_by` from the token used, never from the request.

Requests are validated, and bad input is a 400, never a 500: a reason is required, timestamps must be ISO 8601 strings with a timezone, `duration_minutes` must be a whole number, windows are capped at 7 days, node names must exist in the topology, and a window must be scoped by labels or nodes (it can't cover everything).

## Tests

303 tests with `pytest` and [moto](https://github.com/getmoto/moto), no AWS account needed:

- **engine** (103): holds, absorb, dedupe, close hold to the second, flapping, every folding order, unrelated nodes, alerts without a node, child promotion when the parent closes or re-fires, linking, the severity matrix, maintenance scopes and expiry, out-of-order, retried and redelivered events across episodes, deleted issues, GitHub failures mid-sweep, the sweep time budget, and the concurrency interleavings below
- **store** (58): the in-memory and DynamoDB stores run the *same* tests (create exclusivity, stale-write and stale-delete rejection, tombstones that never move back, suppressions) so the replay results carry over to production
- **maintenance** (56): validation (bad input is a 400), dry-run, create/list/delete, separate operator tokens, `created_by` from the token
- **replay** (15): the exact numbers above
- alert parsing, routing, ingest (bad bodies are a 400; only a firing Watchdog is a heartbeat), heartbeat (including a failed publish), GitHub client, Lambda entry points, and the CDK stack (five arm64 functions, exact API routes, function errors reaching the DLQ, sweeper single-flight, budget and liveness alarm, each secret readable only by the functions that need it)

**Mutation testing.** `python scripts/mutation_check.py` plants 38 deliberate bugs one at a time (hold timers off by one, folding order ignored, stale writes or deletes accepted, a late firing reopening a resolved alert, an old episode's resolve closing a new one, one bad record stopping the sweep, the maintenance API accepting the webhook token, ...) and checks that the tests catch each one. All 38 are caught; CI runs it on every push. A full [mutmut](https://github.com/boxed/mutmut) run over `src/` on every push goes further: it generates about 2,500 mutants and the `mutmut` workflow fails if any survives. The first honest run caught 80%; closing the gaps took 108 new tests (exact responses, log lines, DynamoDB items, retry and boundary behaviour) plus a handful of behaviour-preserving simplifications, and the few genuinely equivalent mutants (e.g. DynamoDB's case-insensitive `SET`) are marked `# pragma: no mutate` with the reason.

**What testing missed, and review found.** The first version of this engine passed its tests and an 18-mutant check. An independent review then found real bugs, most of them reproduced against the code: function errors were not reaching the DLQ (EventBridge's retry policy only covers delivery to Lambda); one deleted issue could stop the sweeper for every alert; a close could delete a record that had just re-fired; a stale read could orphan a new ticket; alerts open for 30 days expired under their ticket; a late, out-of-order firing could open a ticket that never closed; and the maintenance API shared the webhook token. Each now has a test that reproduces it, and a mutant that removes the fix. Earlier, the replay caught two ordering bugs before any test did: children activated before their still-pending root cause, and the backlog after a maintenance window activated in fingerprint order instead of topology order.

## Deploy

```bash
python -m venv .venv && source .venv/bin/activate
pip install -e ".[dev]"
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

3. Add a `Watchdog` alert (`expr: vector(1)`) to Prometheus to turn on the dead man's switch, and give it its own route. Alertmanager only re-sends an unchanged firing alert every `repeat_interval`, which defaults to **4h**; the heartbeat check raises "monitoring is down" after 10 minutes of silence (`MAX_SILENCE_MINUTES`), so without this route it would fire all day:

```yaml
route:
  receiver: tickets
  routes:
    - matchers: ['alertname = "Watchdog"']
      receiver: tickets
      group_wait: 0s
      group_interval: 1m
      repeat_interval: 1m   # well under MAX_SILENCE_MINUTES
```

4. Read the maintenance API token from the secret named in the `OperatorSecretArn` output (`token`).

Before turning the engine on against real alerts, replay a day of your own alert history through it (same JSONL format as [examples/storm.jsonl](examples/storm.jsonl)) and compare against the baseline.

At lab volumes this costs a few cents a month: Lambda, HTTP API, EventBridge and on-demand DynamoDB all scale to zero, and the two secrets are $0.40/month each. The one-minute sweeper is about 43,000 invocations a month, well inside the Lambda free tier.

Works with [gnmi-telemetry-lab](https://github.com/jaredvv/gnmi-telemetry-lab), whose Alertmanager can point straight at this webhook.

## License

MIT
