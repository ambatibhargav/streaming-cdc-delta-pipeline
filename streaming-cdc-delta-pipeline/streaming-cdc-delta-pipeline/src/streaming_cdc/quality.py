"""Data-quality and reconciliation checks (pure Python, unit-tested).

Streaming pipelines fail quietly: a schema change upstream, a burst of
duplicates, or a stalled source rarely raises an exception -- the table just
slowly becomes wrong.  These checks turn "quietly wrong" into a visible,
countable report that a job can alert on.

Checks implemented
------------------
* Schema/contract: required payload fields present, email shape, known
  status values (only for non-delete events).
* Freshness: ingest lag (ingest_ts - event_ts) within a threshold.
* Duplicates / late events: rates from the dedup + watermark stage.
* Reconciliation: every entity seen in the source stream is accounted for in
  the target as either active or tombstoned; no entity is in both states;
  active rows have a payload.  This is the streaming equivalent of the
  row-count reconciliation done after a batch load.
"""

from __future__ import annotations

import re
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from datetime import timedelta

from streaming_cdc.events import ChangeEvent, Operation
from streaming_cdc.merge_logic import TargetRow

REQUIRED_PAYLOAD_FIELDS = ("name", "email", "status")
ALLOWED_STATUSES = {"active", "suspended", "closed"}
_EMAIL_RE = re.compile(r"^[^@\s]+@[^@\s]+\.[^@\s]+$")


@dataclass
class QualityIssue:
    check: str
    entity_id: str
    detail: str


@dataclass
class QualityReport:
    events_checked: int = 0
    issues: list[QualityIssue] = field(default_factory=list)

    @property
    def passed(self) -> bool:
        return not self.issues

    def summary(self) -> dict[str, object]:
        by_check: dict[str, int] = {}
        for issue in self.issues:
            by_check[issue.check] = by_check.get(issue.check, 0) + 1
        return {
            "events_checked": self.events_checked,
            "issue_count": len(self.issues),
            "issues_by_check": by_check,
            "passed": self.passed,
        }


def validate_events(
    events: Iterable[ChangeEvent],
    max_ingest_lag: timedelta = timedelta(hours=1),
) -> QualityReport:
    """Validate a batch of events against the data contract."""
    report = QualityReport()
    for event in events:
        report.events_checked += 1

        lag = event.ingest_ts - event.event_ts
        if lag < timedelta(0):
            report.issues.append(
                QualityIssue(
                    "negative_ingest_lag",
                    event.entity_id,
                    f"{event.event_id}: ingest_ts is before event_ts (clock skew?)",
                )
            )
        elif lag > max_ingest_lag:
            report.issues.append(
                QualityIssue(
                    "excessive_ingest_lag",
                    event.entity_id,
                    f"{event.event_id}: lag {lag} exceeds {max_ingest_lag}",
                )
            )

        if event.operation is Operation.DELETE:
            continue  # deletes legitimately carry no payload

        for name in REQUIRED_PAYLOAD_FIELDS:
            if not str(event.payload.get(name, "")).strip():
                report.issues.append(
                    QualityIssue(
                        "missing_required_field",
                        event.entity_id,
                        f"{event.event_id}: payload missing {name!r}",
                    )
                )
        email = str(event.payload.get("email", ""))
        if email and not _EMAIL_RE.match(email):
            report.issues.append(
                QualityIssue(
                    "invalid_email",
                    event.entity_id,
                    f"{event.event_id}: {email!r} is not a valid email shape",
                )
            )
        status = str(event.payload.get("status", ""))
        if status and status not in ALLOWED_STATUSES:
            report.issues.append(
                QualityIssue(
                    "unknown_status",
                    event.entity_id,
                    f"{event.event_id}: status {status!r} not in {sorted(ALLOWED_STATUSES)}",
                )
            )
    return report


@dataclass
class ReconciliationReport:
    source_entities: int
    target_active: int
    target_tombstoned: int
    missing_in_target: list[str] = field(default_factory=list)
    unexpected_in_target: list[str] = field(default_factory=list)
    active_without_payload: list[str] = field(default_factory=list)

    @property
    def reconciled(self) -> bool:
        return not (
            self.missing_in_target
            or self.unexpected_in_target
            or self.active_without_payload
        )

    def summary(self) -> dict[str, object]:
        return {
            "source_entities": self.source_entities,
            "target_active": self.target_active,
            "target_tombstoned": self.target_tombstoned,
            "missing_in_target": self.missing_in_target,
            "unexpected_in_target": self.unexpected_in_target,
            "active_without_payload": self.active_without_payload,
            "reconciled": self.reconciled,
        }


def reconcile(
    source_entity_ids: Iterable[str],
    target: Mapping[str, TargetRow],
) -> ReconciliationReport:
    """Check that source and target agree about *which entities exist*.

    Every entity the stream has ever mentioned must be in the target exactly
    once -- active, or tombstoned if deleted.  Anything else means events
    were lost (missing) or invented (unexpected).
    """
    source_ids = set(source_entity_ids)
    target_ids = set(target)
    return ReconciliationReport(
        source_entities=len(source_ids),
        target_active=sum(1 for r in target.values() if not r.is_deleted),
        target_tombstoned=sum(1 for r in target.values() if r.is_deleted),
        missing_in_target=sorted(source_ids - target_ids),
        unexpected_in_target=sorted(target_ids - source_ids),
        active_without_payload=sorted(
            entity_id
            for entity_id, row in target.items()
            if not row.is_deleted and not row.payload
        ),
    )
