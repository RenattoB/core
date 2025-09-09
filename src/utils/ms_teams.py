"""Helper functions for interact with MS Teams."""
import os
from datetime import datetime
from zoneinfo import ZoneInfo

import pymsteams


def build_url(job_info: dict):
    """
    Builds run execution details page url.
    """
    url = f"{os.environ['DATABRICKS_WORKSPACE_URL']}/#job/{job_info['JOB_ID']}/run/{job_info['RUN_ID']}"

    return url


def send_notification(status: dict, job_info: dict, msg: str = None):
    """Send job status notifications to MS Teams channels."""
    notification = pymsteams.connectorcard(
        hookurl=os.environ["DATA_NOTIFICATION_CHANNEL"]
    )

    notification.title(status["title"])
    notification.text(status["msg"])
    notification.color(status["color"])

    sec = pymsteams.cardsection()
    sec.addFact("Pipeline", job_info["JOB_NAME"])
    sec.addFact("Status", status["status"])

    dt = datetime.now(ZoneInfo("America/Guatemala")).strftime("%a %d %b %Y, %I:%M%p")
    sec.addFact("Date", f"{dt} (America/Guatemala)")

    if msg is not None:
        sec.addFact("Message", msg)

    sec.linkButton("View log", build_url(job_info))
    notification.addSection(sec)

    notification.send()
