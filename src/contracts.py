"""Versioned data contracts for source CDC and dimension records."""
from datetime import datetime, timezone
import hashlib
import json

CURRENCIES = {"USD", "EUR", "GBP"}
CHANNELS = {"CARD", "ACH", "WIRE", "ATM", "BRANCH"}
STATUSES = {"POSTED", "PENDING", "REVERSED"}


def canonical_json(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def digest(value):
    return hashlib.sha256(canonical_json(value).encode()).hexdigest()


def timestamp(value):
    if not isinstance(value, str):
        raise ValueError("timestamp must be an ISO-8601 string")
    try:
        dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as exc:
        raise ValueError("invalid ISO-8601 timestamp") from exc
    if dt.tzinfo is None:
        raise ValueError("timestamp requires offset")
    return dt.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def validate_event(raw, account_currency):
    """Return normalized canonical row; strict typing prevents amount drift."""
    if not isinstance(raw, dict):
        raise ValueError("record must be an object")
    required = {"event_id", "transaction_id", "op", "version", "event_ts"}
    if not required <= raw.keys():
        raise ValueError("missing CDC fields")
    for key in ("event_id", "transaction_id"):
        if not isinstance(raw[key], str) or not raw[key].strip():
            raise ValueError("blank identifier: " + key)
    if type(raw["version"]) is not int or raw["version"] <= 0:
        raise ValueError("version must be positive integer")
    if raw["op"] not in {"I", "U", "D"}:
        raise ValueError("invalid op")
    row = {k: raw[k] for k in required}
    row["event_ts"] = timestamp(raw["event_ts"])
    if row["op"] == "D":
        return row
    fields = {"txn_ts", "account_id", "amount_cents", "currency", "channel", "status"}
    if not fields <= raw.keys():
        raise ValueError("missing transaction fields")
    row.update({k: raw[k] for k in fields})
    row["txn_ts"] = timestamp(row["txn_ts"])
    if not isinstance(row["account_id"], str) or row["account_id"] not in account_currency:
        raise ValueError("unknown account")
    if row["currency"] not in CURRENCIES or row["currency"] != account_currency[row["account_id"]]:
        raise ValueError("invalid or mismatched currency")
    if type(row["amount_cents"]) is not int or not 0 < abs(row["amount_cents"]) <= 10**10:
        raise ValueError("amount must be nonzero integer cents within limit")
    if row["channel"] not in CHANNELS or row["status"] not in STATUSES:
        raise ValueError("invalid channel or status")
    return row
