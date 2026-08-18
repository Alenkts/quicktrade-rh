"""OCC option symbol utilities for QuickyTrade.

Provides parsing, formatting, and normalization between standardized 21-character
spaced OCC option symbols (e.g. ``"SPY   260818C00560000"``) and broker-specific
representations (such as Robinhood's separate symbol, expiration, strike, and type fields).
"""

from __future__ import annotations

import re
from decimal import Decimal
from typing import Any

# Standard OCC Option Symbol pattern:
# Root (1-6 alphanumeric characters + padding spaces) + YYMMDD + C/P + 8-digit strike (strike * 1000)
OCC_RE = re.compile(
    r"^(?P<root>[A-Z\s]{1,6})\s*"
    r"(?P<yymmdd>\d{6})"
    r"(?P<cp>[CP])"
    r"(?P<strike_thou>\d{8})$",
    re.IGNORECASE,
)


def parse_occ_symbol(occ: str) -> dict[str, Any] | None:
    """Parses standard OCC option symbol into its constituents.

    Returns:
        Dict containing root symbol, expiration_date (YYYY-MM-DD),
        option_type ('call'|'put'), strike (Decimal), right ('C'|'P'),
        expiry_yymmdd (YYMMDD), and strike_float (float), or None if parsing fails.
    """
    if not occ:
        return None
    match = OCC_RE.match(occ.strip().upper())
    if not match:
        return None
    root = match.group("root").strip()
    date_str = match.group("yymmdd")
    cp = match.group("cp").upper()
    strike_str = match.group("strike_thou")

    # Expiration: YYMMDD -> YYYY-MM-DD
    year = f"20{date_str[0:2]}"
    month = date_str[2:4]
    day = date_str[4:6]
    expiration_date = f"{year}-{month}-{day}"

    option_type = "call" if cp == "C" else "put"
    strike_decimal = Decimal(int(strike_str)) / Decimal("1000")

    return {
        "symbol": root,
        "expiration_date": expiration_date,
        "option_type": option_type,
        "strike": strike_decimal,
        "strike_float": float(strike_decimal),
        "right": cp,
        "expiry_yymmdd": date_str,
    }


def build_occ_symbol(
    root: str = "",
    expiry_date_or_yymmdd: str = "",
    strike: Decimal | float | int = 0,
    right_or_type: str = "",
    symbol: str | None = None,
    expiration_date: str | None = None,
    strike_price: Decimal | float | int | None = None,
    option_type: str | None = None,
) -> str:
    """Constructs a standard 21-character spaced OCC option symbol.

    Supports both generic and Robinhood-specific keyword arguments.
    """
    actual_root = symbol if symbol is not None else root
    actual_expiry = expiration_date if expiration_date is not None else expiry_date_or_yymmdd
    actual_strike = strike_price if strike_price is not None else strike
    actual_type = option_type if option_type is not None else right_or_type

    clean_root = actual_root.strip().upper()

    # Normalize expiry to YYMMDD
    expiry = actual_expiry.replace("-", "").replace("/", "")
    if len(expiry) == 8:
        expiry = expiry[2:]  # YYYYMMDD -> YYMMDD

    cp = "C" if actual_type.upper() in ("C", "CALL") else "P"
    strike_val = Decimal(str(actual_strike))
    strike_int = int((strike_val * Decimal("1000")).to_integral_value())
    strike_str = f"{strike_int:08d}"

    return f"{clean_root:<6}{expiry}{cp}{strike_str}"


def normalize_occ_symbol(occ: str) -> str:
    """Normalizes any OCC symbol format into the standard 21-character spaced OCC format."""
    parsed = parse_occ_symbol(occ)
    if parsed:
        return build_occ_symbol(
            root=parsed["symbol"],
            expiry_date_or_yymmdd=parsed["expiry_yymmdd"],
            strike=parsed["strike"],
            right_or_type=parsed["right"],
        )
    return occ.strip()
