"""Serverless alarm-to-ticket pipeline.

Alertmanager ──HTTPS──> API Gateway ──> ingest λ ──> EventBridge bus ──rule──> ticketer λ ──> GitHub Issues
                                            │                                     │  (retries, then DLQ)
                                            └── heartbeats ──> DynamoDB <─────────┘
                     EventBridge schedule ──> heartbeat λ ──(missing heartbeat alert)──> bus
"""

from __future__ import annotations

from pathlib import Path

from aws_cdk import (
    CfnOutput,
    Duration,
    RemovalPolicy,
    Stack,
)
from aws_cdk import (
    aws_apigatewayv2 as apigw,
)
from aws_cdk import (
    aws_apigatewayv2_integrations as integrations,
)
from aws_cdk import (
    aws_cloudwatch as cloudwatch,
)
from aws_cdk import (
    aws_dynamodb as dynamodb,
)
from aws_cdk import (
    aws_events as events,
)
from aws_cdk import (
    aws_events_targets as targets,
)
from aws_cdk import (
    aws_lambda as lambda_,
)
from aws_cdk import (
    aws_logs as logs,
)
from aws_cdk import (
    aws_secretsmanager as secretsmanager,
)
from aws_cdk import (
    aws_sqs as sqs,
)
from constructs import Construct

SRC = str(Path(__file__).resolve().parent.parent / "src")


class AlarmToTicketStack(Stack):
    def __init__(self, scope: Construct, construct_id: str, *, github_repo: str, **kwargs) -> None:
        super().__init__(scope, construct_id, **kwargs)

        self.table = dynamodb.Table(
            self,
            "State",
            partition_key=dynamodb.Attribute(name="pk", type=dynamodb.AttributeType.STRING),
            billing_mode=dynamodb.BillingMode.PAY_PER_REQUEST,
            time_to_live_attribute="expires_at",
            point_in_time_recovery_specification=dynamodb.PointInTimeRecoverySpecification(
                point_in_time_recovery_enabled=True
            ),
            removal_policy=RemovalPolicy.DESTROY,
        )

        # webhook_token is generated; set github_token after deploy (see README).
        self.secret = secretsmanager.Secret(
            self,
            "Tokens",
            description="alarm-to-ticket webhook and GitHub tokens",
            generate_secret_string=secretsmanager.SecretStringGenerator(
                secret_string_template='{"github_token": "REPLACE_ME"}',
                generate_string_key="webhook_token",
                exclude_punctuation=True,
                password_length=40,
            ),
        )

        self.bus = events.EventBus(self, "Bus", event_bus_name="alarms")
        self.bus.archive(
            "Archive",
            event_pattern=events.EventPattern(source=["alarm-to-ticket"]),
            retention=Duration.days(14),  # replay alerts after an outage or a bug fix
        )

        env = {
            "TABLE_NAME": self.table.table_name,
            "SECRET_ARN": self.secret.secret_arn,
            "EVENT_BUS_NAME": self.bus.event_bus_name,
            "GITHUB_REPO": github_repo,
        }

        self.ingest = self._function("Ingest", "alarm_to_ticket.ingest.handler", env)
        self.ticketer = self._function("Ticketer", "alarm_to_ticket.ticketer.handler", env)
        self.heartbeat = self._function("Heartbeat", "alarm_to_ticket.heartbeat.handler", env)

        self.secret.grant_read(self.ingest)
        self.secret.grant_read(self.ticketer)
        self.table.grant_read_write_data(self.ingest)
        self.table.grant_read_write_data(self.ticketer)
        self.table.grant_read_write_data(self.heartbeat)
        self.bus.grant_put_events_to(self.ingest)
        self.bus.grant_put_events_to(self.heartbeat)

        api = apigw.HttpApi(self, "Api", description="Alertmanager webhook receiver")
        api.add_routes(
            path="/alerts",
            methods=[apigw.HttpMethod.POST],
            integration=integrations.HttpLambdaIntegration("IngestIntegration", self.ingest),
        )
        stage = api.default_stage.node.default_child
        stage.default_route_settings = apigw.CfnStage.RouteSettingsProperty(
            throttling_burst_limit=50, throttling_rate_limit=20
        )

        self.dlq = sqs.Queue(self, "TicketerDlq", retention_period=Duration.days(14), enforce_ssl=True)
        events.Rule(
            self,
            "AlertsToTicketer",
            event_bus=self.bus,
            event_pattern=events.EventPattern(source=["alarm-to-ticket"], detail_type=["Alert"]),
            targets=[
                targets.LambdaFunction(
                    self.ticketer,
                    retry_attempts=8,
                    max_event_age=Duration.hours(2),
                    dead_letter_queue=self.dlq,
                )
            ],
        )

        events.Rule(
            self,
            "HeartbeatSchedule",
            schedule=events.Schedule.rate(Duration.minutes(5)),
            targets=[targets.LambdaFunction(self.heartbeat)],
        )

        # Alerts that could not be ticketed are the one failure we must not miss.
        cloudwatch.Alarm(
            self,
            "UnticketedAlerts",
            metric=self.dlq.metric_approximate_number_of_messages_visible(period=Duration.minutes(1)),
            threshold=0,
            comparison_operator=cloudwatch.ComparisonOperator.GREATER_THAN_THRESHOLD,
            evaluation_periods=1,
            alarm_description="Alerts failed to become tickets after all retries; inspect the DLQ",
            treat_missing_data=cloudwatch.TreatMissingData.NOT_BREACHING,
        )
        for fn in (self.ingest, self.ticketer, self.heartbeat):
            cloudwatch.Alarm(
                self,
                f"{fn.node.id}Errors",
                metric=fn.metric_errors(period=Duration.minutes(5)),
                threshold=0,
                comparison_operator=cloudwatch.ComparisonOperator.GREATER_THAN_THRESHOLD,
                evaluation_periods=1,
                treat_missing_data=cloudwatch.TreatMissingData.NOT_BREACHING,
            )

        CfnOutput(self, "WebhookUrl", value=f"{api.api_endpoint}/alerts")
        CfnOutput(self, "SecretArn", value=self.secret.secret_arn)

    def _function(self, name: str, handler: str, env: dict[str, str]) -> lambda_.Function:
        return lambda_.Function(
            self,
            name,
            runtime=lambda_.Runtime.PYTHON_3_12,
            architecture=lambda_.Architecture.ARM_64,
            handler=handler,
            code=lambda_.Code.from_asset(SRC, exclude=["**/__pycache__"]),
            environment=env,
            timeout=Duration.seconds(30),
            memory_size=256,
            log_group=logs.LogGroup(
                self, f"{name}Logs", retention=logs.RetentionDays.TWO_WEEKS, removal_policy=RemovalPolicy.DESTROY
            ),
        )
