"""Financial event checks for newly imported Amazon-fulfilled orders."""

import json
from collections import Counter
from datetime import timedelta
from decimal import Decimal, InvalidOperation

import frappe

from .amazon_afn_fee_accounting import FEE_ACCOUNTING_SEPARATE, parse_snapshot

REQUIRED_FIELDS = ("custom_amazon_fee_snapshot", "custom_amazon_fee_status", "custom_amazon_fee_last_retry")
RETRY_HOURS = 6
DAILY_AFTER_DAYS = 14
REVIEW_DAYS = 45
BATCH_SIZE = 25
CENT = Decimal("0.01")


def retry_cutoffs(now):
    """Draft age controls the cadence. A save or failed attempt resets only the wait."""
    return {
        "review": now - timedelta(days=REVIEW_DAYS),
        "daily": now - timedelta(days=DAILY_AFTER_DAYS),
        "short_wait": now - timedelta(hours=RETRY_HOURS),
        "long_wait": now - timedelta(days=1),
    }


def retry_action(creation, modified, now):
    limits = retry_cutoffs(now)
    if creation <= limits["review"]:
        return "review"
    cutoff = limits["long_wait"] if creation <= limits["daily"] else limits["short_wait"]
    return "retry" if modified <= cutoff else "wait"


def marker(so):
    """Only the new importer writes this key. A legacy separate-fee snapshot is not a marker."""
    snapshot = parse_snapshot(so.get("custom_amazon_fee_snapshot")) or {}
    return snapshot.get("afn_check_v1")


def stamp(so, settings, reason):
    # Keep the existing separate-fee snapshot and its accounting fingerprint intact.
    snapshot = parse_snapshot(so.custom_amazon_fee_snapshot) or {}
    snapshot["afn_check_v1"] = dict(settings=settings.name, order=so.amazon_order_id, hold=reason)
    if not reason:
        # Gross item amounts retain merchandise principal before invoice-level discounts.
        principal = sum((amount(item.amount) for item in so.items), Decimal(0))
        snapshot["afn_check_v1"]["principal"] = str(principal.quantize(CENT))
    so.custom_amazon_fee_snapshot = json.dumps(snapshot)
    so.custom_amazon_fee_status = queue_status(settings)


def queue_status(settings):
    return f"AFN finance v1 / {settings.name}"


def amount(value):
    result = Decimal(str(value))
    if not result.is_finite():
        raise ValueError("non-finite amount")
    return result


def hold_reason(order, items, finances, age_hours):
    """Compare the unmodified Orders items with the exact response used to build the SO."""
    try:
        return _check(order, items, finances, age_hours)
    except (InvalidOperation, ValueError, TypeError, KeyError, AttributeError):
        return "Missing or invalid Amazon quantity, amount or currency"


def _check(order, items, finances, age_hours):
    summary = finances["financial_event_summary"]
    if not summary["pagination_complete"]:
        return "Financial Events download incomplete"
    total = amount(order["OrderTotal"]["Amount"])
    currency = order["OrderTotal"]["CurrencyCode"].strip().upper()
    if not currency or set(summary["currencies"]) - {currency} or summary.get("invalid_currency"):
        return "Financial Events currency mismatch"

    for bucket in ("charges", "fees", "tds", "service_fees"):
        if any(row.get("currency") != currency for row in finances[bucket]):
            return "Missing or mismatched event currency"

    expected, prices = Counter(), Counter()
    for item in items:
        if item.get("zero_qty_flag"):
            continue
        sku = (item["item_name"] or "").strip()
        qty = amount(item["qty"])
        free_replacement = order.get("ReplacedOrderId") and total == 0 and not item["amount"]
        valid_currency = item["_price_currency"] == currency or (free_replacement and not item["_price_currency"])
        if not sku or qty <= 0 or qty != int(qty) or not valid_currency:
            return "Missing SKU, invalid quantity or order item currency mismatch"
        expected[sku] += qty
        prices[sku] += amount(item["amount"])
    if not expected:
        return "No active Amazon order items"

    replacement = order.get("ReplacedOrderId") and total == 0 and not any(prices.values())
    shipped, principal = Counter(), Counter()
    for sku, qty, value in summary.get("shipments", []):
        qty = amount(qty)
        if sku not in expected or qty <= 0 or qty != int(qty):
            return "Unexpected shipment SKU or quantity"
        shipped[sku] += qty
        principal[sku] += amount(value)

    if replacement and not shipped and not summary["buyer_charge_total"] and not summary["fee_count"]:
        return ""
    for sku, qty in expected.items():
        if shipped[sku] != qty:
            return f"{sku}: financial events cover {shipped[sku]} of {qty} units"
        if abs(principal[sku] - prices[sku].quantize(CENT)) > CENT:
            return f"{sku}: posted principal {principal[sku]} vs order items {prices[sku]:.2f}"
    if abs(amount(summary["buyer_charge_total"]) - total) > CENT:
        return f"Charges after promotions {summary['buyer_charge_total']} vs order total {total}"
    if any(prices.values()) and summary.get("awaiting_fees") and (age_hours is None or age_hours < 48):
        return "Waiting for seller fees on a paid shipment"
    return ""


def note_shipment(summary, item):
    # Count QuantityShipped once per shipment item, never once per tax or charge row.
    values = []
    paid_fee = False
    try:
        for kind in ("Charge", "Fee", "Promotion"):
            rows = item.get("PromotionList" if kind == "Promotion" else f"Item{kind}List") or []
            for row in rows:
                money = row[kind + "Amount"]
                value = amount(money["CurrencyAmount"])
                if value and not (money.get("CurrencyCode") or "").strip():
                    summary["invalid_currency"] = True
                if kind == "Charge" and row.get("ChargeType") == "Principal":
                    values.append(value)
                if kind == "Fee" and value:
                    paid_fee = True
    except (InvalidOperation, ValueError, TypeError, KeyError, AttributeError):
        summary["pagination_complete"] = False
        return
    principal = sum(values)
    if principal and not paid_fee:
        summary["awaiting_fees"] = True
    summary.setdefault("shipments", []).append(
        ((item.get("SellerSKU") or "").strip(), item.get("QuantityShipped"), str(principal))
    )


# Settlement amounts are signed in marketplace currency. On a separate-fee order,
# compare in company currency using the actual SO rate, never the payout date's FX.
SALE_FEES = {"FBAPERUNITFULFILLMENTFEE": "5315-02", "COMMISSION": "5315-03"}


def posted_fees(orders, company):
    """Read each submitted invoice and fee journal once per batch."""
    invoices = {}
    by_invoice = {}
    for so, si, ccy in frappe.db.sql("""
        SELECT DISTINCT i.sales_order, s.name, s.currency
        FROM `tabSales Invoice Item` i JOIN `tabSales Invoice` s ON s.name=i.parent
        WHERE i.sales_order IN %s AND s.company=%s AND s.docstatus=1 AND s.is_return=0
    """, (tuple(o.name for o in orders), company)):
        invoices.setdefault(so, []).append((si, ccy))
        by_invoice[si] = Counter()
    if by_invoice:
        for si, number, value in frappe.db.sql("""
            SELECT t.parent, a.account_number, SUM(t.tax_amount_after_discount_amount)
            FROM `tabSales Taxes and Charges` t JOIN `tabAccount` a ON a.name=t.account_head
            WHERE t.parenttype='Sales Invoice' AND t.parent IN %s AND a.account_number IN %s
            GROUP BY t.parent, a.account_number
        """, (tuple(by_invoice), tuple(SALE_FEES.values()))):
            by_invoice[si][number] = amount(value)

    journals = {}
    names = tuple(o.custom_amazon_fee_je for o in orders if o.custom_amazon_fee_je)
    if names:
        for so, je, number, value in frappe.db.sql("""
            SELECT j.custom_amazon_source_sales_order, j.name, a.account_number, SUM(d.credit-d.debit)
            FROM `tabJournal Entry` j JOIN `tabJournal Entry Account` d ON d.parent=j.name
            JOIN `tabAccount` a ON a.name=d.account
            WHERE j.name IN %s AND j.company=%s AND j.docstatus=1 AND a.account_number IN %s
            GROUP BY j.custom_amazon_source_sales_order, j.name, a.account_number
        """, (names, company, tuple(SALE_FEES.values()))):
            journals.setdefault((so, je), Counter())[number] = amount(value)
    return invoices, by_invoice, journals


def fee_differences(order, si, totals, by_invoice, journals):
    journal = journals.get((order.name, order.custom_amazon_fee_je), Counter())
    separate = order.custom_amazon_fee_accounting == FEE_ACCOUNTING_SEPARATE
    if separate and (order.name, order.custom_amazon_fee_je) not in journals:
        yield "missing or unverified separate fee journal"
        return
    rate = amount(order.conversion_rate) if separate or journal else 1
    if rate <= 0:
        yield "invalid conversion rate"
        return
    for number in SALE_FEES.values():
        expected = totals[number] * rate
        invoiced = by_invoice[si][number] * rate
        posted = invoiced + journal[number]
        if abs(expected - posted) > CENT or (separate and invoiced):
            unit = "base" if separate or journal else order.currency
            yield (f"{number} ({unit}): cumulative {expected:.2f}, invoice {invoiced:.2f}, "
                   f"fee JE {order.custom_amazon_fee_je or '-'} {journal[number]:.2f}, "
                   f"Amazon minus posted {expected - posted:.2f}")
