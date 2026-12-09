"""Strict single-stream offline replay. No sorting or gap filling silently."""
import json
from pathlib import Path
from datetime import timedelta
from .contracts import MarketBar, digest


def strict_object(pairs):
    obj = {}
    for k, v in pairs:
        if k in obj:
            raise ValueError("Duplicate JSON key")
        obj[k] = v
    return obj


def replay(path: Path) -> dict:
    seen = {}
    last = None
    last_receipt = None
    duplicates = 0
    events = []
    with path.open(encoding="utf-8") as f:
        for number, line in enumerate(f, 1):
            try:
                bar = MarketBar.from_wire(json.loads(line, object_pairs_hook=strict_object))
                if last and bar.key[:3] != last.key[:3]:
                    raise ValueError("Mixed streams")
                if last_receipt is not None and bar.received_at < last_receipt:
                    raise ValueError("Receipt time regression")
                last_receipt = bar.received_at
                if bar.key in seen:
                    if seen[bar.key] != bar.event_id:
                        raise ValueError("Conflicting bar revision; quarantine required")
                    duplicates += 1
                    continue
                if last and bar.open_time != last.open_time + timedelta(hours=1):
                    raise ValueError("Gap or out-of-order bar")
                seen[bar.key] = bar.event_id
                events.append({"event_id": bar.event_id, **bar.to_wire()})
                last = bar
            except (TypeError, ValueError) as exc:
                raise ValueError(f"Line {number}: {exc}") from exc
    if not events:
        raise ValueError("Empty replay")
    return {"mode": "paper", "execution": "not_implemented", "source": last.source,
            "bars": len(events), "duplicates": duplicates, "data_hash": digest(events),
            "first_open_time": events[0]["open_time"], "last_close_time": events[-1]["close_time"]}
