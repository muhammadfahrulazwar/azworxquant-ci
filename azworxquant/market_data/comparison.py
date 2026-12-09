"""Offline CCXT-shaped comparison. Never fetch, never use floating-point for admission."""
from decimal import Decimal
from .core import DataError


def compare(rows, comparison, *, price_tolerance=Decimal("0"), volume_tolerance=Decimal("0")):
    """Compare explicitly supplied closed bars; adapter numeric output is not provenance."""
    for t in (price_tolerance, volume_tolerance):
        if not isinstance(t, Decimal) or not t.is_finite() or t < 0:
            raise DataError("Invalid comparison tolerance")
    expected = {int(item.bar.open_time.timestamp()) * 1000: item.bar for item in rows}
    seen = set()
    differences = []
    for row in comparison:
        if not isinstance(row, (tuple, list)) or len(row) != 6 or type(row[0]) is not int:
            raise DataError("Invalid comparison row")
        if row[0] in seen or row[0] not in expected:
            raise DataError("Unexpected comparison timestamp")
        seen.add(row[0])
        bar = expected[row[0]]
        for field, value in zip(("open", "high", "low", "close", "volume"), row[1:]):
            try:
                if isinstance(value, bool):
                    raise ValueError("Boolean value")
                number = Decimal(str(value))
                if not number.is_finite() or number < 0:
                    raise ValueError("Invalid value")
            except (ArithmeticError, ValueError) as exc:
                raise DataError("Invalid comparison number") from exc
            if abs(number - getattr(bar, field)) > (volume_tolerance if field == "volume" else price_tolerance):
                differences.append((row[0], field))
    return {"missing": sorted(set(expected) - seen), "differences": differences,
            "matched": len(seen), "evidence": "comparison only; never admitted"}
