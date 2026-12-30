"""Signed Amazon settlement refunds. All amounts here are in the invoice currency."""

from collections import defaultdict
from decimal import Decimal, InvalidOperation

from .amazon_tax_accounts import refund_charge_label

CENT = Decimal("0.01")


class RefundReview(ValueError):
    """The settlement cannot safely be represented by a linked credit note."""


def number(value):
    try:
        result = Decimal(str(value))
    except InvalidOperation:
        raise RefundReview(f"Invalid refund number {value!r}") from None
    if not result.is_finite():
        raise RefundReview(f"Non-finite refund number {value!r}")
    return result


def refund_components(rows):
    """Only merchandise rows own quantity. A withholding can have the very same SKU."""
    products = defaultdict(list)
    charges = defaultdict(Decimal)
    details = defaultdict(lambda: defaultdict(Decimal))
    for row in rows:
        if row.get("_invalid_refund_amount"):
            raise RefundReview("Invalid settlement refund amount")
        amount = number(row["amount"])
        if not amount:
            continue
        sku = (row.get("sku") or "").strip()
        kind = (row.get("amount-type") or "").strip().upper()
        desc = (row.get("amount-description") or "").strip().upper()
        if (
            desc == "PRINCIPAL" and kind in ("", "ITEMPRICE", "ITEM PRICE", "PRINCIPAL")
        ) or (kind == "PRINCIPAL" and not desc):
            if not sku:
                raise RefundReview("Merchandise principal has no SKU")
            products[sku].append(row)
            continue

        label = refund_charge_label(kind, desc)
        if not label or label == "PRINCIPAL":
            raise RefundReview(f"Ambiguous refund component {kind!r} / {desc!r}")
        # Normalize the exact V2 label before summing so signed shipping offsets still net.
        if label == "SHIPPING":
            label = "SHIPPINGCHARGE"
        charges[label] += amount
        if sku:
            details[sku][label] += amount

    if not products:
        raise RefundReview("No merchandise principal for a linked credit note")
    return products, {k: v for k, v in charges.items() if v}, details


def refund_lines(sku, rows, item):
    """Return positive (quantity, unit rate) pairs whose extensions exactly refund the principal."""
    amount = -sum(number(r["amount"]) for r in rows)
    billed, rate = number(item.qty), number(item.rate)
    if amount <= 0 or amount != amount.quantize(CENT) or rate <= 0 or amount > billed * rate:
        raise RefundReview(f"{sku}: principal {amount} incompatible with invoice {billed} x {rate}")

    # Do not add repeated quantity fields on taxes, promotions or commissions.
    quantities = []
    for row in rows:
        qty = abs(number(row.get("quantity-refunded") or row.get("quantity refunded") or 0))
        if not qty:
            qty = abs(number(row.get("quantity-purchased") or row.get("quantity purchased") or 0))
        quantities.append(qty)

    if any(q != q.to_integral_value() for q in quantities):
        raise RefundReview(f"{sku}: fractional Amazon quantity")
    if all(quantities):
        units = sum(quantities)
    elif any(quantities):
        raise RefundReview(f"{sku}: inconsistent quantities across principal rows")
    elif amount == billed * rate:
        units = billed
    elif amount % rate == 0:
        units = amount / rate
    elif billed == 1:
        units = Decimal(1)  # partial monetary refund of a single unit
    else:
        raise RefundReview(f"{sku}: ambiguous partial refund without a reliable quantity")

    if units != units.to_integral_value() or not 0 < units <= billed or amount > units * rate:
        raise RefundReview(f"{sku}: invalid return of {units} units for {amount} against {billed} x {rate}")

    # Split indivisible cents over two rates rather than changing quantity or losing
    # cents when ERPNext rounds the unit rate (e.g. 100.00 over three units).
    low, extra = divmod(int(amount / CENT), int(units))
    if not low or (low + bool(extra)) * CENT > rate:
        raise RefundReview(f"{sku}: cannot distribute {amount} over {units} at the billed rate")
    lines = [(int(units) - extra, low * CENT)]
    if extra:
        lines.append((extra, (low + 1) * CENT))
    return lines


def check_amount(label, actual, expected):
    actual, expected = number(actual), number(expected)
    # Ignore only binary floating point noise, never round a real overage down to one cent.
    if round(abs(actual - expected), 9) > CENT:
        raise RefundReview(f"{label}: expected {expected}, calculated {actual}, difference {actual - expected:+}")


def check_credit_note(cn, principal, quantities, charges, expected_total):
    """Check ERPNext's calculated values. Equal and opposite errors can leave a balanced total."""
    actual_items = defaultdict(Decimal)
    actual_charges = defaultdict(Decimal)
    actual_qty = defaultdict(Decimal)
    for item in cn.items:
        sku = item.item_name.strip()
        actual_items[sku] += number(item.net_amount)
        actual_qty[sku] += number(item.qty)
    if actual_qty != quantities:
        raise RefundReview(f"Return quantities changed: expected {quantities}, calculated {dict(actual_qty)}")
    for row in cn.taxes:
        actual_charges[row.account_head] += number(row.tax_amount_after_discount_amount)

    for label, actual, expected in (
        ("Product", actual_items, principal),
        ("Charge", actual_charges, charges),
    ):
        if actual.keys() != expected.keys():
            raise RefundReview(f"{label} rows changed: expected {list(expected)}, calculated {list(actual)}")
        for key, value in expected.items():
            check_amount(f"{label} {key}", actual[key], value)

    check_amount("Merchandise total", cn.net_total, sum(principal.values()))
    check_amount("Credit note total", cn.grand_total, expected_total)
    if cn.rounded_total:
        check_amount("Rounded total", cn.rounded_total, expected_total)
