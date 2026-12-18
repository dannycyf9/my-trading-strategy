"""Offline experiment families. No unregistered result is sufficient for promotion."""
import hashlib
import json
from datetime import date
from pathlib import Path

REGISTRY = Path(__file__).with_name("strategy_trials.json")


def fingerprint(params):
    if not isinstance(params, dict) or not params:
        raise ValueError("missing selected parameters")
    raw = json.dumps(params, sort_keys=True, separators=(",", ":"), allow_nan=False)
    return hashlib.sha256(raw.encode()).hexdigest()


def family(ledger):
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
        return {"count": len(variants), "complete": bool(complete and variants),
                "frozen": frozen, "experiments": row["experiments"]}
    except (ValueError, OSError, KeyError, AttributeError, TypeError):
        return {"count": 0, "complete": False, "frozen": {}, "experiments": []}
