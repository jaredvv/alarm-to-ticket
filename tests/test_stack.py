import aws_cdk as cdk
import pytest
from aws_cdk.assertions import Match, Template

from infra.stack import AlarmToTicketStack


@pytest.fixture(scope="module")
def template():
    app = cdk.App(context={"@aws-cdk/core:validateAgainstDefaultRules": True})
    return Template.from_stack(AlarmToTicketStack(app, "Test", github_repo="example/alerts"))


def test_three_python_functions_on_arm(template):
    template.resource_count_is("AWS::Lambda::Function", 3)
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


def test_heartbeat_runs_every_five_minutes(template):
    template.has_resource_properties("AWS::Events::Rule", {"ScheduleExpression": "rate(5 minutes)"})


def test_state_table_has_ttl_and_pitr(template):
    template.has_resource_properties(
        "AWS::DynamoDB::Table",
        {
            "TimeToLiveSpecification": {"AttributeName": "expires_at", "Enabled": True},
            "PointInTimeRecoverySpecification": {"PointInTimeRecoveryEnabled": True},
        },
    )


def test_webhook_is_post_only_and_throttled(template):
    template.has_resource_properties("AWS::ApiGatewayV2::Route", {"RouteKey": "POST /alerts"})
    template.resource_count_is("AWS::ApiGatewayV2::Route", 1)
    template.has_resource_properties(
        "AWS::ApiGatewayV2::Stage",
        {"DefaultRouteSettings": {"ThrottlingBurstLimit": 50, "ThrottlingRateLimit": 20}},
    )


def test_only_ingest_and_ticketer_can_read_the_secret(template):
    policies = template.find_resources("AWS::IAM::Policy")
    readers = [
        name
        for name, p in policies.items()
        if any(
            "secretsmanager:GetSecretValue" in (s["Action"] if isinstance(s["Action"], list) else [s["Action"]])
            for s in p["Properties"]["PolicyDocument"]["Statement"]
        )
    ]
    assert sorted(r.split("ServiceRole")[0] for r in readers) == ["Ingest", "Ticketer"]
