from src.entities.audit_rules import audit_rules

def audit_batch(
    quarantine_count: int,
    total_count: int,
    duplicates_count: int,
    prev_count: int | None
):
    errors = []

    # Quarantine check
    total_percentage = (quarantine_count / total_count)*100
    total_check = total_percentage > audit_rules.quarantine.threshold_pct
    print(f"[audit_batch] total_check -> {total_check} | {round(total_percentage)}%")
    if total_check:
        errors = [*errors, audit_rules.quarantine.reason_code]

    # Duplis check
    dupli_percentage = (duplicates_count / total_count)*100
    dupli_check = dupli_percentage > audit_rules.duplicate.threshold_pct
    print(f"[audit_batch] dupli_check -> {dupli_check} | {round(dupli_percentage)}%")
    if dupli_check:
        errors = [*errors, audit_rules.duplicate.reason_code]

    # Prev deviation check
    if prev_count == None:
        print("WARNING: prev_count is None")
        return errors
    if prev_count == 0:
        print("WARNING: prev_count is 0")
        errors = [*errors, audit_rules.prev_deviation.other.prev_count_cant_be_0]
    else:
        prev_percentage = (abs(total_count - prev_count) / prev_count)*100
        prev_check = prev_percentage > audit_rules.prev_deviation.threshold_pct
        print(f"[audit_batch] prev_check -> {prev_check} | {round(prev_percentage)}%")
        if prev_check:
            errors = [*errors, audit_rules.prev_deviation.reason_code]

    return errors

def main():
    # Clean batch | Expected to pass everything
    print("Clean batch")
    print(audit_batch(0, 100, 0, 100))
    print("")

    # 40% null Age | Expected to fail the quarantine check, pass the duplis check
    print("40% null Age")
    print(audit_batch(40, 100, 0, 100)) # <- the first 40 is the 40% null Age that gets quarantined
    print("")

    # 3% duplicates | Expected to fail the duplicates check, pass the quarantine check
    print(f"3% duplicates")
    print(audit_batch(3, 100, 3, 100)) # <- 3 duplicates get quarantined
    print("")

    # half a file | Expected to pass
    print("half a file")
    print(audit_batch(0, 50, 0, 100))
    print("")

    # first run | Expected to pass with warning
    print("first run")
    print(audit_batch(0, 100, 0, None))
    print("")

    # first run | Expected to pass with warning
    print("prev count 0")
    print(audit_batch(0, 50, 0, 0))
    print("")

def test_main():
    # Clean batch | Expected to pass everything
    assert audit_batch(0, 100, 0, 100) == []

    # 40% null Age | Expected to fail the quarantine check, pass the duplis check
    assert audit_batch(40, 100, 0, 100) == [audit_rules.quarantine.reason_code]

    # 3% duplicates | Expected to fail the duplicates check, pass the quarantine check
    assert audit_batch(3, 100, 3, 100) == [audit_rules.duplicate.reason_code]

    # half a file | Expected to fail deviation
    assert audit_batch(0, 50, 0, 100) == [audit_rules.prev_deviation.reason_code]

    # first run
    assert audit_batch(0, 100, 0, None) == []

    # prev 0
    assert audit_batch(0, 100, 0, 0) == [audit_rules.prev_deviation.other.prev_count_cant_be_0]

if __name__ == "__main__":
    main()