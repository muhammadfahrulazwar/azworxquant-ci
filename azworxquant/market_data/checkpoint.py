"""Immutable recovery checkpoints. Operator chooses a verified checkpoint ID."""
import json
from ..contracts import canonical_json, parse_utc, utc_text
from ..replay import strict_object
from .core import StorageError, checksum, publish, reconcile, replay_hash
from .dataset import hex_id


def save(store, keys, start, end):
    keys = tuple(keys)
    rows = reconcile(store, keys, start, end, complete=False)
    record = {"schema": 1, "start": utc_text(start), "end": utc_text(end),
              "receipts": list(keys), "replay_hash": replay_hash(rows)}
    data = canonical_json(record)
    key = checksum(data)
    publish(store.root / "checkpoints" / (key + ".json"), data)
    return key


def restore(store, key):
    try:
        data = (store.root / "checkpoints" / (hex_id(key) + ".json")).read_bytes()
        if checksum(data) != key:
            raise StorageError("Checkpoint checksum mismatch")
        m = json.loads(data, object_pairs_hook=strict_object)
        if canonical_json(m) != data or m["schema"] != 1:
            raise StorageError("Invalid checkpoint")
        start, end = parse_utc(m["start"]), parse_utc(m["end"])
        keys = tuple(m["receipts"])
        rows = reconcile(store, keys, start, end, complete=False)
        if replay_hash(rows) != m["replay_hash"]:
            raise StorageError("Checkpoint replay mismatch")
        return start, end, keys
    except (OSError, KeyError, TypeError, ValueError) as exc:
        raise StorageError("Checkpoint restore failed") from exc
