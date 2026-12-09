"""Multi-market instrument and read-only market-data contracts for V6.1 Mission 10 & 10B.

Covers Forex/Metals (XAU/USD, EUR/USD, GBP/USD), Crypto (CCXT-shaped read-only
metadata mapped from pinned upstream cd8f0d53209ccdce049e9025d6bab1c83db395b4),
and Solana memecoins (PumpPortal/Helius/DEX Screener architectural interfaces).
Metadata mappers only; no live exchange connections, wallets, paid endpoints,
or order submission.
"""

from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
import hashlib
import re

SOLANA_MINT_RE = re.compile(r"^[1-9A-HJ-NP-Za-km-z]{32,44}$")


def _parse_decimal(value: object, name: str, *, positive: bool = False, non_negative: bool = False) -> Decimal:
    if isinstance(value, bool):
        raise ValueError(f"{name} must be numeric, not bool")
    try:
        dec = Decimal(str(value))
    except (InvalidOperation, ValueError, TypeError) as exc:
        raise ValueError(f"invalid decimal for {name}: {value!r}") from exc
    if not dec.is_finite():
        raise ValueError(f"{name} must be finite")
    if positive and dec <= 0:
        raise ValueError(f"{name} must be > 0")
    if non_negative and dec < 0:
        raise ValueError(f"{name} must be >= 0")
    return dec


@dataclass(frozen=True)
class MarketInstrument:
    symbol: str
    market_class: str  # "forex_metals" | "crypto" | "solana_memecoin"
    instrument_id: str
    price_precision: int
    price_tick: Decimal
    quantity_step: Decimal
    min_quantity: Decimal
    session: str
    typical_spread: Decimal
    fee_bps: Decimal
    rollover_bps: Decimal
    slippage_bps: Decimal
    data_admission: str = "synthetic-only"
    specification_source: str = "synthetic-contract-only"
    is_connected_live: bool = False


FOREX_METALS_SPECS: dict[str, MarketInstrument] = {
    "XAU/USD": MarketInstrument(
        symbol="XAU/USD",
        market_class="forex_metals",
        instrument_id="XAU/USD.V6SIM",
        price_precision=2,
        price_tick=Decimal("0.01"),
        quantity_step=Decimal("1"),
        min_quantity=Decimal("1"),
        session="24/5 EST (UTC-05:00)",
        typical_spread=Decimal("0.20"),
        fee_bps=Decimal("2.5"),
        rollover_bps=Decimal("0.5"),
        slippage_bps=Decimal("1.0"),
    ),
    "EUR/USD": MarketInstrument(
        symbol="EUR/USD",
        market_class="forex_metals",
        instrument_id="EUR/USD.V6SIM",
        price_precision=5,
        price_tick=Decimal("0.00001"),
        quantity_step=Decimal("1000"),
        min_quantity=Decimal("1000"),
        session="24/5 UTC",
        typical_spread=Decimal("0.00010"),
        fee_bps=Decimal("1.0"),
        rollover_bps=Decimal("0.3"),
        slippage_bps=Decimal("0.5"),
    ),
    "GBP/USD": MarketInstrument(
        symbol="GBP/USD",
        market_class="forex_metals",
        instrument_id="GBP/USD.V6SIM",
        price_precision=5,
        price_tick=Decimal("0.00001"),
        quantity_step=Decimal("1000"),
        min_quantity=Decimal("1000"),
        session="24/5 UTC",
        typical_spread=Decimal("0.00015"),
        fee_bps=Decimal("1.2"),
        rollover_bps=Decimal("0.4"),
        slippage_bps=Decimal("0.8"),
    ),
}


@dataclass(frozen=True)
class NormalizedMarketQuote:
    event_utc: datetime
    instrument_id: str
    symbol: str
    bid: Decimal
    ask: Decimal
    source: str
    source_sha256: str

    def __post_init__(self) -> None:
        if self.event_utc.tzinfo is None or self.event_utc.utcoffset() != timezone.utc.utcoffset(None):
            raise ValueError("event_utc must be UTC")
        if self.bid <= 0 or self.ask < self.bid:
            raise ValueError("invalid bid/ask quote")


class CCXTReadOnlyAdapter:
    """Offline metadata mapper aligned with CCXT (MIT, cd8f0d53). Not a live exchange client."""

    upstream_revision = "cd8f0d53209ccdce049e9025d6bab1c83db395b4"
    upstream_license = "MIT"
    can_submit_orders = False
    is_connected_live = False

    def map_market_metadata(self, ccxt_market: dict) -> MarketInstrument:
        symbol = str(ccxt_market["symbol"])
        precision = ccxt_market.get("precision", {})
        mode = str(ccxt_market.get("precisionMode", "DECIMAL_PLACES")).upper()
        raw_price = precision.get("price", 2)
        if mode in {"TICK_SIZE", "4"}:
            price_tick = _parse_decimal(raw_price, "precision.price", positive=True)
            exp = price_tick.normalize().as_tuple().exponent
            price_prec = max(0, -int(exp))
        elif mode in {"DECIMAL_PLACES", "2", "SIGNIFICANT_DIGITS", "3"}:
            if isinstance(raw_price, bool) or not isinstance(raw_price, int) or raw_price < 0:
                raise ValueError(f"invalid decimal precision: {raw_price!r}")
            price_prec = raw_price
            price_tick = Decimal(10) ** (-price_prec)
        else:
            raise ValueError(f"unsupported CCXT precisionMode: {mode}")

        raw_amt_prec = precision.get("amount", 4)
        if mode in {"TICK_SIZE", "4"}:
            qty_step = _parse_decimal(raw_amt_prec, "precision.amount", positive=True)
        else:
            if isinstance(raw_amt_prec, bool) or not isinstance(raw_amt_prec, int) or raw_amt_prec < 0:
                raise ValueError(f"invalid amount precision: {raw_amt_prec!r}")
            qty_step = Decimal(10) ** (-raw_amt_prec)

        limits_amt = ccxt_market.get("limits", {}).get("amount", {})
        min_qty = _parse_decimal(limits_amt.get("min", ccxt_market.get("min_qty", qty_step)), "limits.amount.min", positive=True)

        return MarketInstrument(
            symbol=symbol,
            market_class="crypto",
            instrument_id=f"{symbol}.{str(ccxt_market.get('exchange', 'CCXT_RO')).upper()}",
            price_precision=price_prec,
            price_tick=price_tick,
            quantity_step=qty_step,
            min_quantity=min_qty,
            session="24/7 UTC",
            typical_spread=_parse_decimal(ccxt_market.get("typical_spread", "0.10"), "typical_spread", non_negative=True),
            fee_bps=_parse_decimal(ccxt_market.get("taker_bps", "10.0"), "taker_bps", non_negative=True),
            rollover_bps=Decimal("0"),
            slippage_bps=Decimal("2.0"),
            data_admission=str(ccxt_market.get("data_admission", "synthetic-only")),
            specification_source="ccxt-metadata-mapper-offline",
            is_connected_live=False,
        )

    def normalize_ticker(self, ticker: dict, instrument: MarketInstrument, raw_sha256: str) -> NormalizedMarketQuote:
        ts_ms = int(ticker["timestamp"])
        dt = datetime.fromtimestamp(ts_ms / 1000.0, tz=timezone.utc)
        return NormalizedMarketQuote(
            event_utc=dt,
            instrument_id=instrument.instrument_id,
            symbol=instrument.symbol,
            bid=_parse_decimal(ticker["bid"], "bid", positive=True),
            ask=_parse_decimal(ticker["ask"], "ask", positive=True),
            source="ccxt-readonly-fixture",
            source_sha256=raw_sha256,
        )


@dataclass(frozen=True)
class TokenRiskMetadata:
    mint_authority_revoked: bool
    freeze_authority_revoked: bool
    top10_holder_pct: Decimal
    liquidity_usd: Decimal

    @property
    def passes_basic_checks(self) -> bool:
        return (
            self.mint_authority_revoked
            and self.freeze_authority_revoked
            and self.top10_holder_pct <= Decimal("35.0")
            and self.liquidity_usd >= Decimal("10000")
        )


@dataclass(frozen=True)
class SolanaTokenRecord:
    mint: str
    symbol: str
    decimals: int
    pool_address: str
    provider_provenance: str
    price_usd: Decimal
    fee_bps: Decimal
    slippage_bps: Decimal
    risk: TokenRiskMetadata


class SolanaMarketAdapter:
    """Offline synthetic mapper for PumpPortal/Helius/DEX Screener shaped records."""

    can_create_wallet = False
    can_submit_transactions = False
    is_connected_live = False

    def normalize_token(self, payload: dict) -> tuple[MarketInstrument, SolanaTokenRecord]:
        mint = str(payload.get("mint", ""))
        if not SOLANA_MINT_RE.fullmatch(mint):
            raise ValueError("invalid complete Solana base58 mint address")
        for flag in ("mint_authority_revoked", "freeze_authority_revoked"):
            if type(payload.get(flag)) is not bool:
                raise ValueError(f"{flag} must be an explicit bool")
        decimals = payload.get("decimals")
        if type(decimals) is not int or not (0 <= decimals <= 18):
            raise ValueError(f"invalid Solana token decimals: {decimals!r}")

        top10 = _parse_decimal(payload["top10_holder_pct"], "top10_holder_pct", non_negative=True)
        if top10 > Decimal("100"):
            raise ValueError("top10_holder_pct cannot exceed 100")

        risk = TokenRiskMetadata(
            mint_authority_revoked=payload["mint_authority_revoked"],
            freeze_authority_revoked=payload["freeze_authority_revoked"],
            top10_holder_pct=top10,
            liquidity_usd=_parse_decimal(payload["liquidity_usd"], "liquidity_usd", positive=True),
        )
        record = SolanaTokenRecord(
            mint=mint,
            symbol=str(payload["symbol"]),
            decimals=decimals,
            pool_address=str(payload["pool_address"]),
            provider_provenance=str(payload["provider_provenance"]),
            price_usd=_parse_decimal(payload["price_usd"], "price_usd", positive=True),
            fee_bps=_parse_decimal(payload.get("fee_bps", "100"), "fee_bps", non_negative=True),
            slippage_bps=_parse_decimal(payload.get("slippage_bps", "150"), "slippage_bps", non_negative=True),
            risk=risk,
        )
        instrument = MarketInstrument(
            symbol=f"{record.symbol}/USD",
            market_class="solana_memecoin",
            instrument_id=f"{record.mint}.SOL_RO",
            price_precision=9,
            price_tick=Decimal("0.000000001"),
            quantity_step=Decimal("1"),
            min_quantity=Decimal("1"),
            session="24/7 UTC",
            typical_spread=Decimal("0.0001"),
            fee_bps=record.fee_bps,
            rollover_bps=Decimal("0"),
            slippage_bps=record.slippage_bps,
            data_admission="synthetic-only",
            specification_source="solana-metadata-mapper-offline",
            is_connected_live=False,
        )
        return instrument, record


def list_supported_markets() -> list[dict]:
    """Return sanitized market catalog for the operator dashboard."""
    return [
        {
            "symbol": spec.symbol,
            "market_class": spec.market_class,
            "instrument_id": spec.instrument_id,
            "price_precision": spec.price_precision,
            "session": spec.session,
            "data_admission": spec.data_admission,
            "specification_source": spec.specification_source,
            "is_connected_live": spec.is_connected_live,
        }
        for spec in FOREX_METALS_SPECS.values()
    ]


def digest_payload(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()
