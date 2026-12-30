"""Row ownership for the legacy and current Amazon V2 settlement formats."""

import re
from collections import defaultdict

SALES_TYPES = {"order", "order_retrocharge"}
REFUND_TYPES = {"refund", "refund_retrocharge"}
ORDER_TYPES = SALES_TYPES | REFUND_TYPES

# Map the current amount-type to the same posting key as the legacy description.
_FBA_BASE_FEES = {
    "FBA INVENTORY STORAGE FEE": "STORAGE FEE",
    "FBA LONG TERM STORAGE FEE": "STORAGERENEWALBILLING",
    "FBA INBOUND PLACEMENT SERVICE FEE": "FBA INBOUND PLACEMENT SERVICE FEE",
    "FBA REMOVAL ORDER: RETURN FEE": "REMOVALCOMPLETE",
    "FBA REMOVAL ORDER: DISPOSAL FEE": "DISPOSALCOMPLETE",
}
_RETURN_RATE_FEE = re.compile(
    r"FBA CUSTOMER RETURNS FEE \(NON-APPAREL AND NON-SHOES\)"
    r"(?: FOR ASIN: [A-Z0-9]{10}(?: \(\d{4}-\d{2}-\d{2} TO \d{4}-\d{2}-\d{2}\))?)?"
)
_REIMBURSEMENTS = {
    "FREE_REPLACEMENT_REFUND_ITEMS", "WAREHOUSE_DAMAGE", "WAREHOUSE_LOST",
    "MISSING_FROM_INBOUND_CLAWBACK", "MISSING_FROM_INBOUND",
    "REFUNDCOMMISSION", "SHIPPINGCHARGEBACK",
}


def is_canonical_amazon_order_id(value) -> bool:
    """Settlement order-id may also contain an opaque FBA transaction token."""
    return bool(re.fullmatch(r"\d{3}-\d{7}-\d{7}", str(value or "").strip()))


def _label(row, field):
    return " ".join((row.get(field) or "").split()).upper()


def _fee_key(transaction, kind, description, linked, currency):
    # An order-shaped removal ID is valid here. Never apply the generic "Base fee"
    # label alone, or map taxes and promotions by their parent amount-type.
    if transaction == "fbafees" and description in {"BASE", "BASE FEE"}:
        if _RETURN_RATE_FEE.fullmatch(kind):
            return "RETURN RATE ADJUSTMENT"
        return _FBA_BASE_FEES.get(kind)
    if linked:
        return None
    if transaction == "liquidations" and kind == "ITEMPRICE" and description == "PRINCIPAL":
        return "LIQUIDATION PROCEEDS"
    if (
        transaction == "fbafees" and currency == "CAD"
        and kind == "FBA INVENTORY STORAGE FEE"
        and description == "TAX ON FEE - GENERAL SALES AND USE TAX"
    ):
        return "STORAGE FEE"
    if transaction == "other-transaction":
        if kind == "OTHER-TRANSACTION" and description in {
            "INBOUND TRANSPORTATION FEE - ADJUSTMENT",
            "INBOUND TRANSPORTATION FEE - REVERSAL",
        }:
            return "INBOUND TRANSPORTATION FEE"
        if (
            kind == "INBOUND DEFECT FEE"
            and description == "INBOUND DEFECT FEE - SHIPMENTS DELIVERED TO THE WRONG LOCATION"
        ):
            return "INBOUND DEFECT FEE"
    if transaction in {"other-transaction", "amazonfees"}:
        if description == "SUBSCRIPTION FEE" or (
            kind == "SUBSCRIPTION FEE" and description in {"BASE", "BASE FEE"}
        ):
            return "SUBSCRIPTION FEE"
    # These posting keys require the specific report fields checked above.
    if description in {"SUBSCRIPTION FEE", "RETURN RATE ADJUSTMENT", "INBOUND DEFECT FEE", "LIQUIDATION PROCEEDS"}:
        return None
    return description


def classify_fees(rows, transfer_row, accounts):
    """Assign each non-order row once. Fees are debit-positive, reimbursements credit-positive."""
    fees = defaultdict(float)
    reimbursements = 0.0
    unknown = {}
    currency = _label(transfer_row or {}, "currency")
    for row in rows:
        if row is transfer_row:
            continue
        amount = float(row["amount"])
        if not amount:
            continue
        transaction = (row.get("transaction-type") or "").strip().lower()
        order_id = (row.get("order-id") or "").strip()
        # ShippingChargeback and RefundCommission already enter the order net.
        if transaction in ORDER_TYPES and order_id:
            continue

        kind = _label(row, "amount-type")
        desc = _label(row, "amount-description")
        linked = is_canonical_amazon_order_id(order_id)
        reason = "unmapped"
        if transaction in ORDER_TYPES:
            reason = "missing order ID"
        elif desc == "COMPENSATED_CLAWBACK":
            # Amazon reports this as inventory reimbursement, but it has a dedicated
            # expense account. Credits reverse the same account.
            if accounts.get(desc):
                fees[desc] -= amount
                continue
            reason = "missing clawback account"
        elif desc in _REIMBURSEMENTS or "REIMBURSEMENT" in desc or "REIMBURSEMENT" in kind:
            reimbursements += amount
            continue
        else:
            # V2 usually supplies currency only on the payout row.
            row_currency = _label(row, "currency")
            effective_currency = currency if row_currency in ("", currency) else ""
            key = _fee_key(transaction, kind, desc, linked, effective_currency)
            if key and accounts.get(key):
                fees[key] -= amount
                continue
            if key in accounts:
                reason = f"missing account for {key}"

        group = (transaction, kind, desc, reason)
        detail = unknown.setdefault(group, {"count": 0, "net": 0.0, "order": ""})
        detail["count"] += 1
        detail["net"] += amount
        if linked and not detail["order"]:
            detail["order"] = order_id
    return reimbursements, fees, unknown
