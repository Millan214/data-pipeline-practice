from datetime import datetime, timezone
import uuid
from names_generator import generate_name

def new_run_timestamp() -> str:
    ts = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    return f"{ts}_{uuid.uuid4().hex[:8]}"

def new_run_date() -> str:
    ts = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    return ts

def new_run_id() -> str:
    return generate_name()