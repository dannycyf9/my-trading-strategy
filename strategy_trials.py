"""Offline experiment families. No unregistered result is sufficient for promotion."""
import hashlib
import json
import sqlite3
from datetime import date
from pathlib import Path

REGISTRY = Path(__file__).with_name("strategy_trials.json")


def fingerprint(params):
    if not isinstance(params, dict) or not params:
        raise ValueError("missing selected parameters")
    raw = json.dumps(params, sort_keys=True, separators=(",", ":"), allow_nan=False)
    return hashlib.sha256(raw.encode()).hexdigest()


def family(ledger, trials_db=None):
    try:
        doc = json.loads(REGISTRY.read_text())
        row = doc["families"][ledger]
        if doc["schema"] != 1 or not doc["history"] or not doc["metric"] or not doc["expected_improvement"]:
            raise ValueError
        variants = set()
        frozen = {}
        complete = row["complete"] is True
        for item in row["experiments"]:
            version = item["version"]
            if not version or not item["hypothesis"] or not isinstance(item["evaluated"], list):
                raise ValueError
            for variant in item["evaluated"]:
                if not isinstance(variant, str) or not variant:
                    raise ValueError
                variants.add((version, variant))
                params = item.get("params", {}).get(variant)
                if not item["frozen"] or not params:
                    complete = False
                else:
                    key = (version, fingerprint(params))
                    frozen[key] = date.fromisoformat(item["frozen"])
        local = trials_db or REGISTRY.parent / "state/optimization/loop.sqlite3"
        if local.exists():
            db = sqlite3.connect(local.resolve().as_uri()+"?mode=ro",uri=True)
            try:
                for version, day, params in db.execute(
                        "SELECT version,frozen,params FROM trials WHERE engine=?", (ledger,)):
                    variants.add((version, "candidate"))
                    frozen[version,fingerprint(json.loads(params))] = date.fromisoformat(day)
            finally:
                db.close()
        return {"count": len(variants), "complete": bool(complete and variants),
                "frozen": frozen, "experiments": row["experiments"]}
    except (sqlite3.Error, ValueError, OSError, KeyError, AttributeError, TypeError):
        return {"count": 0, "complete": False, "frozen": {}, "experiments": []}
