"""Reconcile one bot-owned GitHub issue per failing scraper after each run."""

from datetime import datetime, timedelta, timezone
import json
import os
import re
import subprocess


SOURCES = {
    "gcr": "GCR",
    "rakuten": "Rakuten",
    "aeroplan": "Aeroplan",
    "tcb": "TopCashback",
    "swagbucks": "Swagbucks",
    "airmiles": "Air Miles",
}
LABEL = "scraper-alert"
ESCALATED = "[24h+] "


def api(path, **changes):
    cmd = ["gh", "api", f"repos/{os.environ['GITHUB_REPOSITORY']}/issues{path}"]
    if changes:
        method = "PATCH" if path else "POST"
        cmd.extend(["--method", method, "--input", "-"])
    else:
        cmd.extend(["--paginate", "--slurp"])
    return json.loads(subprocess.check_output(
        cmd, input=json.dumps(changes) if changes else None, text=True
    ))


def matches(issue, slug):
    if "pull_request" in issue or issue["user"]["login"] != "github-actions[bot]":
        return False
    body = issue["body"] or ""
    if body.startswith(f"<!-- scraper-alert:{slug} -->"):
        return True
    # Adopt alerts from the former workflow only when they name one source.
    return (
        issue["title"].startswith("Scraper failure on ")
        and body.startswith("The following scrapers failed during the [workflow run](")
        and re.findall(r"^- (.+)$", body, re.M) == [SOURCES[slug]]
    )


def reconcile(slug, outcome, issues, run_url, now):
    """Return a summary and whether this run crossed the escalation threshold."""
    if outcome not in ("success", "failure"):
        return "Not run", False

    alerts = sorted(
        (i for i in issues if matches(i, slug)),
        key=lambda i: i["created_at"], reverse=True,
    )
    # Use the most recent legacy alert. Earlier issues may belong to outages
    # separated by healthy runs and must not inflate this incident's duration.
    to_close = alerts if outcome == "success" else alerts[1:]
    for issue in to_close:
        api(f"/{issue['number']}", state="closed",
            state_reason="completed" if outcome == "success" else "not_planned")
    if outcome == "success":
        return ("Recovered" if alerts else "OK"), False

    name = SOURCES[slug]
    title = f"Scraper failure: {name}"
    body = (f"<!-- scraper-alert:{slug} -->\n"
            f"{name} failed in [this workflow run]({run_url}). "
            "Check the scraper logs before relying on these rates.\n\n"
            "This issue closes automatically after a successful refresh.")
    if not alerts:
        issue = api("", title=title, body=body, labels=[LABEL])
        return f"Failed · #{issue['number']}", False

    issue = alerts[0]
    number = issue["number"]
    started = datetime.fromisoformat(issue["created_at"].replace("Z", "+00:00"))
    overdue = now - started >= timedelta(hours=24)
    if overdue and not issue["title"].startswith(ESCALATED):
        api(f"/{number}", title=ESCALATED + title,
            body=body + "\n\n**No successful refresh for at least 24 hours.**")
        return f"Escalated after 24h · #{number}", True
    return f"Still failing · #{number}", False


def main():
    pages = api(f"?state=open&labels={LABEL}&per_page=100")
    issues = [issue for page in pages for issue in page]
    url = (f"{os.environ['GITHUB_SERVER_URL']}/{os.environ['GITHUB_REPOSITORY']}"
           f"/actions/runs/{os.environ['GITHUB_RUN_ID']}")
    now = datetime.now(timezone.utc)
    escalate = False
    with open(os.environ["GITHUB_STEP_SUMMARY"], "a", encoding="utf-8") as summary:
        print("### Scraper results\n\n| Portal | Result |\n| --- | --- |", file=summary)
        for slug, name in SOURCES.items():
            outcome = os.environ[f"OUTCOME_{slug.upper()}"]
            result, crossed = reconcile(slug, outcome, issues, url, now)
            print(f"| {name} | {result} |", file=summary)
            if outcome == "failure":
                level = "error" if crossed else "warning"
                print(f"::{level}::{name} — {result}")
            escalate |= crossed
    # One failed-run notification per ongoing incident, not one every 12 hours.
    if escalate:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
