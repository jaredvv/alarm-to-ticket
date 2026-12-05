import aws_cdk as cdk
import pytest
from aws_cdk.assertions import Match, Template

from infra.stack import AlarmToTicketStack


@pytest.fixture(scope="module")
def template():
    # Skip asset bundling (pip installs); the bundler is exercised by `cdk synth` in CI.
    app = cdk.App(context={"@aws-cdk/core:validateAgainstDefaultRules": True, "aws:cdk:bundling-stacks": []})
    return Template.from_stack(AlarmToTicketStack(app, "Test", github_repo="example/alerts"))


def test_five_python_functions_on_arm(template):
    template.resource_count_is("AWS::Lambda::Function", 5)
    template.all_resources_properties("AWS::Lambda::Function", {"Runtime": "python3.12", "Architectures": ["arm64"]})


def test_ticketer_retries_then_dead_letters(template):
    template.has_resource_properties(
        "AWS::Events::Rule",
        {
            "EventPattern": {"source": ["alarm-to-ticket"], "detail-type": ["Alert"]},
            "Targets": [
                Match.object_like(
                    {
                        "RetryPolicy": {"MaximumRetryAttempts": 8, "MaximumEventAgeInSeconds": 7200},
                        "DeadLetterConfig": Match.any_value(),
                    }
                )
            ],
        },
    )


def test_dlq_depth_is_alarmed(template):
    template.has_resource_properties(
        "AWS::CloudWatch::Alarm",
        {"MetricName": "ApproximateNumberOfMessagesVisible", "Threshold": 0},
    )


def test_heartbeat_and_sweeper_schedules(template):
    template.has_resource_properties("AWS::Events::Rule", {"ScheduleExpression": "rate(5 minutes)"})
    template.has_resource_properties("AWS::Events::Rule", {"ScheduleExpression": "rate(1 minute)"})


def test_sweeper_is_single_flight_and_alarmed_when_silent(template):
    template.has_resource_properties(
        "AWS::Lambda::Function",
        {"Handler": "alarm_to_ticket.ticketer.sweep_handler", "ReservedConcurrentExecutions": 1},
    )
    template.has_resource_properties(
        "AWS::CloudWatch::Alarm",
        {"MetricName": "Invocations", "ComparisonOperator": "LessThanThreshold", "TreatMissingData": "breaching"},
    )


def test_hold_timers_are_configured(template):
    template.has_resource_properties(
        "AWS::Lambda::Function",
        {"Environment": {"Variables": Match.object_like({"OPEN_HOLD_SECONDS": "120", "CLOSE_HOLD_SECONDS": "300"})}},
    )


def test_state_table_has_ttl_and_pitr(template):
    template.has_resource_properties(
        "AWS::DynamoDB::Table",
        {
            "TimeToLiveSpecification": {"AttributeName": "expires_at", "Enabled": True},
            "PointInTimeRecoverySpecification": {"PointInTimeRecoveryEnabled": True},
        },
    )


def test_api_routes_are_exactly_these_and_throttled(template):
    routes = sorted(r["Properties"]["RouteKey"] for r in template.find_resources("AWS::ApiGatewayV2::Route").values())
    assert routes == ["DELETE /suppressions/{id}", "GET /suppressions", "POST /alerts", "POST /suppressions"]
    template.has_resource_properties(
        "AWS::ApiGatewayV2::Stage",
        {"DefaultRouteSettings": {"ThrottlingBurstLimit": 50, "ThrottlingRateLimit": 20}},
    )


def _secret_readers(template) -> dict[str, list[str]]:
    """secret logical id -> function names whose role can read it."""
    secrets = template.find_resources("AWS::SecretsManager::Secret")
    readers: dict[str, list[str]] = {sid: [] for sid in secrets}
    for name, p in template.find_resources("AWS::IAM::Policy").items():
        for st in p["Properties"]["PolicyDocument"]["Statement"]:
            actions = st["Action"] if isinstance(st["Action"], list) else [st["Action"]]
            if "secretsmanager:GetSecretValue" in actions:
                readers[st["Resource"]["Ref"]].append(name.split("ServiceRole")[0])
    return {sid: sorted(r) for sid, r in readers.items()}


def test_each_secret_is_readable_only_by_the_functions_that_need_it(template):
    readers = {sid.rstrip("0123456789ABCDEF"): r for sid, r in _secret_readers(template).items()}
    assert readers == {
        "Tokens": ["Ingest", "Sweeper", "Ticketer"],  # webhook auth and GitHub
        "OperatorTokens": ["Maintenance"],  # the webhook token can't create suppression windows
    }


def test_ticketer_function_errors_reach_the_dlq(template):
    """EventBridge's own retry/DLQ only covers delivery. Function errors need Lambda's on-failure destination."""
    configs = template.find_resources("AWS::Lambda::EventInvokeConfig")
    by_fn = {
        c["Properties"]["FunctionName"]["Ref"].rstrip("0123456789ABCDEF"): c["Properties"] for c in configs.values()
    }
    ticketer = by_fn["Ticketer"]
    assert ticketer["MaximumRetryAttempts"] == 2
    assert ticketer["MaximumEventAgeInSeconds"] == 7200
    dlq = next(iter(template.find_resources("AWS::SQS::Queue")))
    assert ticketer["DestinationConfig"]["OnFailure"]["Destination"] == {"Fn::GetAtt": [dlq, "Arn"]}
    assert by_fn["Sweeper"]["MaximumRetryAttempts"] == 0  # the next scheduled sweep is the retry


def test_sweeper_has_room_for_its_budget(template):
    template.has_resource_properties(
        "AWS::Lambda::Function",
        {
            "Handler": "alarm_to_ticket.ticketer.sweep_handler",
            "Timeout": 120,
            "Environment": {"Variables": Match.object_like({"SWEEP_BUDGET_SECONDS": "45"})},
        },
    )
