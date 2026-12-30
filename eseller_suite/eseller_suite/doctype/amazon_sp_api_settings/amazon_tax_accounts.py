"""Amazon buyer taxes and marketplace deductions share one company chart of accounts."""

import frappe


# Keep Amazon's canonical spelling for the Account Name check. Settlement labels
# can arrive in upper case, unlike the mixed-case Financial Events labels.
_ORIGINAL_ACCOUNTS = {
    "Tax": "2115-01",
    "MarketplaceFacilitatorTax-Principal": "2115-02",
    "GiftWrapTax": "2115-03",
    "ShippingTax": "2115-04",
}
_NEW_ACCOUNTS = {
    "LowValueGoodsTax-Principal": "2115-05",
    "LowValueGoodsTax-Shipping": "2115-06",
    "MarketplaceFacilitatorTax-Other": "2115-07",
    "MarketplaceFacilitatorTax-Shipping": "2115-08",
    "MarketplaceFacilitatorVAT-Principal": "2115-09",
    "MarketplaceFacilitatorVAT-Shipping": "2115-10",
}
TAX_ACCOUNTS = {**_ORIGINAL_ACCOUNTS, **_NEW_ACCOUNTS}
NEW_TAX_NUMBERS = frozenset(_NEW_ACCOUNTS.values())
_LABELS = {label.upper(): label for label in TAX_ACCOUNTS}
_REGULATORY_FEE = "MarketplaceFacilitatorRegulatoryFee-Principal"


class AmazonTaxAccountError(ValueError):
    """The affected document needs an explicit, valid account before posting."""


def _company_chart(company):
    # Fetch once per company per job. Validate only accounts used by this document.
    charts = getattr(frappe.local, "amazon_tax_charts", None)
    if charts is None:
        charts = frappe.local.amazon_tax_charts = {}
    if company not in charts:
        rows = frappe.get_all(
            "Account",
            filters={"company": company, "account_number": ["in", ["2115", *TAX_ACCOUNTS.values()]]},
            fields=[
                "name", "account_number", "account_name", "parent_account", "company",
                "disabled", "is_group", "root_type", "account_currency",
            ],
        )
        chart = {}
        for row in rows:
            # A duplicate number must never depend on database row order.
            chart[row.account_number] = row if row.account_number not in chart else None
        charts[company] = chart
    return charts[company]


def _validate_tax_label(label, *, withheld=False):
    """Withholding containers can contain labels with no tax keyword at all."""
    key = (label or "").strip().upper()
    if key in _LABELS or key == _REGULATORY_FEE.upper():
        return
    if withheld or any(token in key for token in ("TAX", "VAT", "WITHHOLD", "WITHHELD")):
        raise AmazonTaxAccountError(f"Unmapped Amazon tax or withholding {label!r}")


def refund_charge_label(kind, description):
    """Handle named taxes in either V2 field and reject unknown withholding rows."""
    # Both fields have been stripped and uppercased by the refund parser.
    if kind in _LABELS or kind == _REGULATORY_FEE.upper():
        if description in _LABELS and description != kind:
            raise AmazonTaxAccountError(f"Conflicting Amazon tax labels {kind!r} / {description!r}")
        return kind
    label = description or kind
    _validate_tax_label(label, withheld=any(t in kind for t in ("WITHHELD", "WITHHOLD", "TAX", "VAT")))
    return label


def tax_account(company, label, *, withheld=False):
    """Return an explicit account, or None only for ordinary non-tax charges."""
    key = (label or "").strip().upper()
    _validate_tax_label(label, withheld=withheld)
    if key == _REGULATORY_FEE.upper():
        # This existing fee reverses RegulatoryFee, not buyer tax. Never create it.
        account = frappe.db.get_value("Account", {
            "company": company, "account_name": f"Amazon {_REGULATORY_FEE}",
            "root_type": "Expense", "is_group": 0, "disabled": 0,
        })
        if not account:
            raise AmazonTaxAccountError(f"{company}: missing Amazon {_REGULATORY_FEE} fee account")
        return account

    canonical = _LABELS.get(key)
    if not canonical:
        return None

    number = TAX_ACCOUNTS[canonical]
    chart = _company_chart(company)
    parent, account = chart.get("2115"), chart.get(number)
    if not (
        parent and parent.company == company and parent.is_group and not parent.disabled
        and parent.root_type == "Liability"
        and account and account.company == company and not account.is_group and not account.disabled
        and account.root_type == "Liability" and account.account_currency == "USD"
        and account.parent_account == parent.name
        and (account.account_name or "").strip().upper() == f"AMAZON {key}"
    ):
        raise AmazonTaxAccountError(
            f"{company}: expected {number} - Amazon {canonical}, an active USD liability ledger "
            "under the active 2115 liability group. Check account number, name, parent and type."
        )
    return account.name
