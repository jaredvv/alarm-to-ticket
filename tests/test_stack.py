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


def test_heartbeat_cannot_read_the_secret(template):
    policies = template.find_resources("AWS::IAM::Policy")
    readers = [
        name
        for name, p in policies.items()
        if any(
            "secretsmanager:GetSecretValue" in (s["Action"] if isinstance(s["Action"], list) else [s["Action"]])
            for s in p["Properties"]["PolicyDocument"]["Statement"]
        )
    ]
    assert sorted(r.split("ServiceRole")[0] for r in readers) == ["Ingest", "Maintenance", "Sweeper", "Ticketer"]
