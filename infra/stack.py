"""Serverless alarm-to-ticket pipeline.

Alertmanager ─HTTPS─> API Gateway ─> ingest λ ─> EventBridge bus ─rule─> ticketer λ ─> GitHub Issues
                          │                                                  │ (2 retries, then DLQ)
                          └─ /suppressions ─> maintenance λ ─┐               │
                                                             v               v
                                   schedule (1 min) ─> sweeper λ <──> DynamoDB (alerts, windows, heartbeats)
                                   schedule (5 min) ─> heartbeat λ ─(heartbeat missing)─> bus
"""

from __future__ import annotations

import hashlib
import importlib.util
import shutil
import subprocess
import sys
from pathlib import Path

import jsii
from aws_cdk import (
    AssetHashType,
    BundlingOptions,
    CfnOutput,
    DockerImage,
    Duration,
    ILocalBundling,
    RemovalPolicy,
    Stack,
)
from aws_cdk import aws_apigatewayv2 as apigw
from aws_cdk import aws_apigatewayv2_integrations as integrations
from aws_cdk import aws_cloudwatch as cloudwatch
from aws_cdk import aws_dynamodb as dynamodb
from aws_cdk import aws_events as events
from aws_cdk import aws_events_targets as targets
from aws_cdk import aws_lambda as lambda_
from aws_cdk import aws_lambda_destinations as destinations
from aws_cdk import aws_logs as logs
from aws_cdk import aws_secretsmanager as secretsmanager
from aws_cdk import aws_sqs as sqs
from constructs import Construct

ROOT = Path(__file__).resolve().parent.parent
PACKAGE = ROOT / "src" / "alarm_to_ticket"
LAMBDA_REQUIREMENTS = ROOT / "requirements-lambda.txt"


@jsii.implements(ILocalBundling)
class _LocalBundler:
    """Build the Lambda bundle with the local pip, no Docker needed.

    PyYAML has compiled wheels, so it is fetched for the Lambda platform
    (arm64); blast-radius is pure Python.
    """

    def __init__(self, topology: Path | None):
        self.topology = topology

    def try_bundle(self, output_dir: str, *args, **kwargs) -> bool:
        if importlib.util.find_spec("pip"):
            pip = [sys.executable, "-m", "pip", "install", "--quiet", "--target", output_dir]
            platform = ["--platform", "manylinux2014_aarch64", "--python-version", "3.12", "--only-binary=:all:"]
        elif shutil.which("uv"):  # uv-managed venvs ship without pip
            pip = ["uv", "pip", "install", "--quiet", "--target", output_dir]
            platform = [
                "--python-platform",
                "aarch64-manylinux2014",
                "--python-version",
                "3.12",
                "--only-binary",
                ":all:",
            ]
        else:
            return False  # fall back to Docker bundling
        for line in LAMBDA_REQUIREMENTS.read_text().splitlines():
            req = line.split("#")[0].strip()
            if not req:
                continue
            if req.lower().startswith("pyyaml"):
                subprocess.run([*pip, *platform, req], check=True)
            else:
                subprocess.run([*pip, "--no-deps", req], check=True)
        dest = Path(output_dir) / "alarm_to_ticket"
        shutil.copytree(PACKAGE, dest, dirs_exist_ok=True, ignore=shutil.ignore_patterns("__pycache__"))
        if self.topology:
            shutil.copyfile(self.topology, dest / "topology.yml")
        return True


def _bundle_hash(topology: Path | None) -> str:
    h = hashlib.sha256()
    for f in sorted(PACKAGE.rglob("*")):
        if f.is_file() and "__pycache__" not in f.parts:
            h.update(f.relative_to(PACKAGE).as_posix().encode())
            h.update(f.read_bytes())
    h.update(LAMBDA_REQUIREMENTS.read_bytes())
    if topology:
        h.update(topology.read_bytes())
    return h.hexdigest()


class AlarmToTicketStack(Stack):
    def __init__(
        self,
        scope: Construct,
        construct_id: str,
        *,
        github_repo: str,
        topology: Path | None = None,
        open_hold_seconds: int = 120,
        close_hold_seconds: int = 300,
        **kwargs,
    ) -> None:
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
        # Only ingest (webhook auth) and the functions that call GitHub read this one.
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

        # A separate token for the maintenance API, so the credential in the Alertmanager
        # config can't create suppression windows. Add {"operators": {"name": "token"}}
        # to give each person their own; created_by is recorded from the token used.
        self.operator_secret = secretsmanager.Secret(
            self,
            "OperatorTokens",
            description="alarm-to-ticket maintenance API tokens",
            generate_secret_string=secretsmanager.SecretStringGenerator(
                secret_string_template='{"name": "operator"}',
                generate_string_key="token",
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

        self.code = lambda_.Code.from_asset(
            str(PACKAGE.parent),
            asset_hash_type=AssetHashType.CUSTOM,
            asset_hash=_bundle_hash(topology),
            bundling=BundlingOptions(
                image=DockerImage.from_registry("public.ecr.aws/sam/build-python3.12"),
                local=_LocalBundler(topology),
                # Only reached when neither pip nor uv is on the machine running cdk.
                command=["bash", "-c", "echo 'bundling needs pip or uv where cdk runs' >&2; exit 1"],
            ),
        )

        env = {
            "TABLE_NAME": self.table.table_name,
            "SECRET_ARN": self.secret.secret_arn,
            "OPERATOR_SECRET_ARN": self.operator_secret.secret_arn,
            "EVENT_BUS_NAME": self.bus.event_bus_name,
            "GITHUB_REPO": github_repo,
            "OPEN_HOLD_SECONDS": str(open_hold_seconds),
            "CLOSE_HOLD_SECONDS": str(close_hold_seconds),
            "SWEEP_BUDGET_SECONDS": "45",  # well inside the sweeper's timeout
        }

        self.ingest = self._function("Ingest", "alarm_to_ticket.ingest.handler", env)
        self.ticketer = self._function("Ticketer", "alarm_to_ticket.ticketer.handler", env)
        # One sweep at a time: overlapping sweeps would just fight over the same records.
        self.sweeper = self._function(
            "Sweeper", "alarm_to_ticket.ticketer.sweep_handler", env, concurrency=1, timeout=Duration.seconds(120)
        )
        self.maintenance = self._function("Maintenance", "alarm_to_ticket.maintenance.handler", env)
        self.heartbeat = self._function("Heartbeat", "alarm_to_ticket.heartbeat.handler", env)

        for fn in (self.ingest, self.ticketer, self.sweeper):
            self.secret.grant_read(fn)
        self.operator_secret.grant_read(self.maintenance)
        for fn in (self.ingest, self.ticketer, self.sweeper, self.maintenance, self.heartbeat):
            self.table.grant_read_write_data(fn)
        self.bus.grant_put_events_to(self.ingest)
        self.bus.grant_put_events_to(self.heartbeat)

        api = apigw.HttpApi(self, "Api", description="Alertmanager webhook receiver and maintenance windows")
        api.add_routes(
            path="/alerts",
            methods=[apigw.HttpMethod.POST],
            integration=integrations.HttpLambdaIntegration("IngestIntegration", self.ingest),
        )
        maint = integrations.HttpLambdaIntegration("MaintenanceIntegration", self.maintenance)
        api.add_routes(path="/suppressions", methods=[apigw.HttpMethod.GET, apigw.HttpMethod.POST], integration=maint)
        api.add_routes(path="/suppressions/{id}", methods=[apigw.HttpMethod.DELETE], integration=maint)
        stage = api.default_stage.node.default_child
        stage.default_route_settings = apigw.CfnStage.RouteSettingsProperty(
            throttling_burst_limit=50, throttling_rate_limit=20
        )

        self.dlq = sqs.Queue(self, "TicketerDlq", retention_period=Duration.days(14), enforce_ssl=True)
        # EventBridge invokes Lambda asynchronously. The rule's retry policy and DLQ below only
        # cover *delivery* to Lambda; once Lambda accepts the event, a function error is retried
        # by Lambda's own async settings. Those must send failures to the DLQ too, or an alert
        # that keeps failing is silently discarded after Lambda's retries.
        self.ticketer.configure_async_invoke(
            retry_attempts=2, max_event_age=Duration.hours(2), on_failure=destinations.SqsDestination(self.dlq)
        )
        # The next scheduled sweep is the retry.
        self.sweeper.configure_async_invoke(retry_attempts=0)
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
            "SweepSchedule",
            schedule=events.Schedule.rate(Duration.minutes(1)),
            targets=[targets.LambdaFunction(self.sweeper)],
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
        # A sweeper that stops running freezes every hold timer: nothing opens or closes.
        cloudwatch.Alarm(
            self,
            "SweeperNotRunning",
            metric=self.sweeper.metric_invocations(period=Duration.minutes(5), statistic="Sum"),
            threshold=1,
            comparison_operator=cloudwatch.ComparisonOperator.LESS_THAN_THRESHOLD,
            evaluation_periods=2,
            alarm_description="The sweeper has not run for 10 minutes; hold timers are frozen",
            treat_missing_data=cloudwatch.TreatMissingData.BREACHING,
        )
        for fn in (self.ingest, self.ticketer, self.sweeper, self.maintenance, self.heartbeat):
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
        CfnOutput(self, "SuppressionsUrl", value=f"{api.api_endpoint}/suppressions")
        CfnOutput(self, "SecretArn", value=self.secret.secret_arn)
        CfnOutput(self, "OperatorSecretArn", value=self.operator_secret.secret_arn)

    def _function(
        self,
        name: str,
        handler: str,
        env: dict[str, str],
        concurrency: int | None = None,
        timeout: Duration | None = None,
    ):
        return lambda_.Function(
            self,
            name,
            runtime=lambda_.Runtime.PYTHON_3_12,
            architecture=lambda_.Architecture.ARM_64,
            handler=handler,
            code=self.code,
            environment=env,
            timeout=timeout or Duration.seconds(60),
            memory_size=256,
            reserved_concurrent_executions=concurrency,
            log_group=logs.LogGroup(
                self, f"{name}Logs", retention=logs.RetentionDays.TWO_WEEKS, removal_policy=RemovalPolicy.DESTROY
            ),
        )
