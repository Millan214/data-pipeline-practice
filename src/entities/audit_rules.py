from dataclasses import dataclass, field


@dataclass(frozen=True)
class AuditRule:
    threshold_pct: float
    reason_code: str


@dataclass(frozen=True)
class PrevDeviationCodes:
    prev_count_cant_be_0: str = "PREV_COUNT_CANT_BE_0"


@dataclass(frozen=True)
class PrevDeviationRule(AuditRule):
    other: PrevDeviationCodes = field(default_factory=PrevDeviationCodes)


@dataclass(frozen=True)
class AuditRules:
    quarantine: AuditRule = AuditRule(
        threshold_pct=5,
        reason_code="QUARANTINE_PERCENTAGE_OVER_TOTAL_EXCEEDS_THRESHOLD",
    )
    duplicate: AuditRule = AuditRule(
        threshold_pct=1,
        reason_code="DUPLICATE_PERCENTAGE_OVER_TOTAL_EXCEEDS_THRESHOLD",
    )
    prev_deviation: PrevDeviationRule = PrevDeviationRule(
        threshold_pct=3,
        reason_code="ROW_COUNT_DEVIATION_OVER_LAST_BATCH_EXCEEDS_THRESHOLD",
    )


audit_rules = AuditRules()
