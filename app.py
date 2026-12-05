#!/usr/bin/env python3
import os
from pathlib import Path

import aws_cdk as cdk

from infra.stack import AlarmToTicketStack

app = cdk.App()
topology = app.node.try_get_context("topology")  # e.g. -c topology=examples/topology.yml
AlarmToTicketStack(
    app,
    "AlarmToTicket",
    # Issues are opened here. Override with: cdk deploy -c github_repo=owner/name
    github_repo=app.node.try_get_context("github_repo") or "jaredvv/alarm-to-ticket",
    topology=Path(topology) if topology else None,
    env=cdk.Environment(
        account=os.getenv("CDK_DEFAULT_ACCOUNT"),
        region=os.getenv("CDK_DEFAULT_REGION", "us-east-1"),
    ),
)
app.synth()
