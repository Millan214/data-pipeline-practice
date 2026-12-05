from dataclasses import dataclass


@dataclass(frozen=True)
class RowReason:
    reason_code: str


@dataclass(frozen=True)
class RowReasons:
    duplicate: RowReason = RowReason(
        reason_code="ROW_IS_DUPLICATED",
    )


row_reasons = RowReasons()
