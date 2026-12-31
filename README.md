# eSeller Suite (Forked and Enhanced for Amazon Integration with ERPNext)

This is a **forked and heavily modified version** of the original [efeone/eseller_suite](https://github.com/efeone/eseller_suite) repository. The original project is an e-commerce integration suite for ERPNext, but this fork focuses on **drastic improvements to Amazon Seller Central integrations**, including settlement reconciliation, FBA inventory syncing, and Amazon Pay processing. These changes make it more robust, idempotent, and suitable for high-volume Amazon sellers using ERPNext.

If you're looking for enhanced Amazon-SP-API-based tools for ERPNext (e.g., automated journal entries, refunds, inventory reconciliation, and payment transfers), this fork is optimized for that. It preserves core functionality from the original while overhauling key scripts for better error handling, performance, and compliance with Amazon's APIs.

## Key Changes from the Original Repo
This fork introduces **drastic modifications** to the core logic in several files, based on real-world usage and debugging. Highlights include:
- **amazon_process_settlement_report.py**: 
  - [Settlement fee classification](#settlement-fee-classification) supports legacy and current V2 fee labels, signed reversals and grouped diagnostics.
  - Enhanced idempotency for refunds and cancellations (e.g., handles concurrent cancellations, legacy adjustments, and stricter duplicate checks).
  - Improved handling of multi-currency settlements, exchange rates, and late document allocations.
  - Added queuing for journal entry finalization with rounding adjustments.
  - Better filtering and sorting of reports using `after_date` and internal settlement dates.
  - Decryption and decompression for encrypted reports.
  - Shortening of remarks in GL/Payment Ledger Entries to reduce database bloat.
- **amazon_sync_fba_inventory.py**:
  - Daily (scheduled at 8 AM) FBA inventory sync with aggregation across marketplaces.
  - Handles inbound inventory transfers and reconciliations, skipping non-stock items.
  - Improved error handling for negative stock, zero valuations, and batch/serial items.
  - Throttling to avoid API rate limits.
- **amazon_pay_process_settlement_report.py**:
  - Processes Amazon Pay settlements for fees and transfers.
  - Creates consolidated journal entries for pending fees and payment entries for net transfers.
  - Checks account balances before creating entries to prevent overdrafts.
  - Scheduled to run daily at 1 AM.
- **General Improvements**:
  - Better logging, debugging toggles, and timezone-aware scheduling.
  - Compatibility with ERPNext v14/v15 (tested on Python 3.12).
  - Removal of noisy errors and addition of retries for locked documents.
  - No external package installations required (uses ERPNext's built-in libs like pycryptodome).

These changes make the app more reliable for production use, especially for sellers dealing with refunds, multi-marketplace inventory, and automated accounting in ERPNext.

## Features
- **Amazon Settlement Reconciliation**: Automates processing of V2 settlement reports via Amazon's Reports API. Handles orders, refunds, fees, promotions, and creates/cancels Sales Invoices, Credit Notes, and Journal Entries in ERPNext.
- **FBA Inventory Sync**: Daily synchronization of Fulfillable By Amazon (FBA) inventory levels to ERPNext warehouses, including inbound transfers and stock reconciliations.
- **Amazon Pay Settlements**: Processes pay settlement reports to create journal entries for fees and payment entries for bank transfers.
- **Idempotency and Error Resilience**: Prevents duplicates, handles concurrent operations, and logs errors without crashing.
- **Scheduling**: Built-in hooks for daily/hourly runs via ERPNext's scheduler.
- **Multi-Currency Support**: Uses ERPNext's exchange rates for accurate accounting.
- **Debug Mode**: Toggleable for testing without affecting production schedules.

## Prerequisites
- ERPNext v14 or v15 installed and running.
- Amazon Seller Central account with SP-API access (including Reports, Inventory, and Finances roles).
- Custom fields/doctypes from the original eSeller Suite app (this fork assumes they're installed).
- Python libraries like `pycryptodome`, `requests`, `pytz` (already in ERPNext environments).

### ERPNext v15 Sales Invoice mapping

When [the eSeller Sales Order override](eseller_suite/eseller_suite/custom_script/sales_order/sales_order.py) handles invoice mapping, the third argument is the ERPNext mapping options dictionary or JSON string. A nonempty `filtered_children` list restricts eligible lines to those Sales Order Item names. Missing or empty lists retain all eligible lines. Invalid selections stop mapping. The public mapper checks permissions. Only the internal AFN submission path uses the private mapper with the permission override.

[Workflow Automation](https://github.com/caseclub/workflow_automation/blob/latest_release/workflow_automation/hooks.py) registers the same upstream route. Frappe uses the last registered override. Check which app handles the route on the staging site. This change leaves hook order unchanged.

On staging, map a submitted order with two billable lines and select one. Verify the invoice contains only that row, carries the Amazon fields and excludes fully billed rows. Repeat without filters and with insufficient permissions. Confirm an AFN submission still creates its draft. No migration or new fields are required.

### Stock Entry history on ERPNext v15

The FBA reconciliation trace reads the optional `Stock Entry.custom_wa_work_order` installed by [Workflow Automation](https://github.com/caseclub/workflow_automation/blob/latest_release/docs/features/manufacturing/README.md) for Material Transfer and Material Receipt. Older rows still use `work_order`. Conflicting links remain unresolved. Only a qualifying native Manufacture row can confirm finished output. The link does not change stock calculations, allocation, posting or scheduling.

This reader can ship before the Workflow Automation migration. Check the compact trace with legacy, migrated, conflicting and missing links on the same exact ledger child. Confirm that ordinary transfers never become verified manufacturing receipts.

### ERPNext v15 stock balance compatibility

Both [the Sales Order override](eseller_suite/eseller_suite/custom_script/sales_order/sales_order.py) and [the Amazon invoice helper](eseller_suite/eseller_suite/doctype/amazon_sp_api_settings/sales_order.py) import `get_stock_balance` from `erpnext.stock.utils`. Newer v15 releases no longer expose it through `stock_ledger`. Keep the item code, warehouse and invoice posting date together when checking stock. The submitting user needs the applicable Item and Warehouse permissions.

During a staging upgrade, check the migration log for skipped fixtures even if Bench finishes successfully. A failed Sales Order import can interrupt another app’s custom field sync. When WooCommerce Fusion is installed, compare its `fixtures/custom_field.json` entries with the restored Custom Field records by DocType, field name and field type.

## Installation
1. **Clone the Repository**:
   ```
   git clone https://github.com/caseclub/eseller_suite.git
   cd eseller_suite
   ```

2. **Install the App in ERPNext**:
   From your ERPNext bench directory:
   ```
   bench get-app https://github.com/caseclub/eseller_suite
   bench --site your-site-name install-app eseller_suite
   bench migrate
   ```

3. **Configure Amazon SP-API Settings**:
   - Go to ERPNext > Amazon SP API Settings > Create a new document.
   - Fill in your Amazon credentials: Access Key ID, Secret Key, Refresh Token, etc.
   - Set custom fields like warehouses (e.g., `afn_warehouse`, `custom_amazon_inbound_warehouse`), accounts (e.g., `custom_amazon_usd_clearing_account`), and marketplaces.
   - Enable scheduling in hooks.py (already included).

4. **Enable Scheduler**:
   Ensure ERPNext's background jobs are running: `bench start-scheduler`.

## Usage
### Running Manually (for Testing)
- Settlement Processing: `frappe.call("eseller_suite.eseller_suite.doctype.amazon_sp_api_settings.amazon_process_settlement_report.process_settlements")`
- FBA Inventory Sync: `frappe.call("eseller_suite.eseller_suite.doctype.amazon_sp_api_settings.amazon_sync_fba_inventory.process_fba_inventory")`
- Amazon Pay Settlements: `frappe.call("eseller_suite.eseller_suite.doctype.amazon_sp_api_settings.amazon_pay_process_settlement_report.process_settlement_reports")`

### Scheduled Runs
- Settlements run daily through `process_settlements()`. The hourly long worker checks new AFN orders against locally recorded settlements.
- FBA Inventory: Runs hourly but executes only at 8 AM system time.
- Amazon Pay: Runs hourly but executes only at 1 AM system time.

### Debugging
- Set `DEBUG = True` in the scripts to enable verbose prints.
- Check ERPNext logs for errors (e.g., `frappe.log_error` calls).

### Customization
- Adjust `after_date` in settings to filter reports.
- Modify warehouse/account mappings in `get_currency_accounts_map()`.

### Daily settlement retries and recovery

The daily job selects the four newest eligible reports. For a submitted settlement, it revisits open sales, separate fees and refunds. Scheduled workers check elapsed time before each report and between orders during this late allocation. After 30 minutes the worker finishes its current unit of work, commits and queues the remainder on the long queue. The one-hour RQ limit still applies to each job. Discovery, initial journal creation and a single order are not split mid-transaction. Direct console runs stay inline.

The two job IDs `amazon-settlement-sync` and `amazon-settlement-sync-resume` alternate so a running worker cannot suppress its own continuation. The next worker downloads the same report document, checks the submitted journal and report contents for a paused allocation, then resumes in original report order. Later reports retain their place. A failed handoff or a continuation making no progress fails the job. Check the RQ failure and Error Log before retrying. Avoid overlapping manual runs.

For late invoice, credit note and reclassification allocations, the worker takes fresh locks on the journal, target and source row. It caps the amount at the remaining row and open balance. Timestamp and lock conflicts get up to two retries before commit. An interrupted commit may already have posted. Check the submitted Journal Entry references and invoice outstanding amounts before taking action. Leave posted amounts in place. The next daily run can pick up any remaining eligible balance while the report is still selected. If it has aged out, compare the original report with the unapplied row and use Payment Reconciliation only for a verified open amount. The hourly AFN job covers enrolled sales only.

Deploy the updated code to the long workers. This retry change requires no new fields or migration. The existing AFN migration requirements below still apply. On an isolated bench, shorten the work budget and run a submitted report with several late invoices, then a second report. Verify that payments appear once, fees and refunds finish, and the second report runs. Repeat with a competing payment and an interrupted commit. Confirm that an already applied row stays untouched and only a remaining balance can be reconciled.

### Split shipments on Amazon-fulfilled orders

The importer checks new Amazon-fulfilled (AFN) Sales Orders before submission. It writes an `afn_check_v1` marker on first save in the existing Sales Order `custom_amazon_fee_snapshot`. This identifies the Amazon settings and order and records the reason for a hold. The check uses the existing `custom_amazon_fee_status` and `custom_amazon_fee_last_retry` fields. Missing fields trigger an Error Log alert. The importer also records the failure in Amazon Failed Sync Record. See `amazon_afn_fee_accounting.setup_custom_fields` for their definitions. Existing unmarked orders keep their previous processing paths. There is no historical backfill.

[The importer](eseller_suite/eseller_suite/doctype/amazon_sp_api_settings/amazon_repository.py) uses [the AFN checks](eseller_suite/eseller_suite/doctype/amazon_sp_api_settings/amazon_afn_finance.py) to compare each active SKU's order quantity and principal with all pages of shipment events. Currency must agree. Merchandise per SKU and total buyer charges after promotions must each reconcile within 0.01 in the order currency. Verified zero-value replacements can have no shipments. For a paid shipment without any item fee, allow 48 hours from Amazon's last order update before accepting a possible fee-free sale. Amazon can still post later fees.

A partial result leaves an item-only draft with no partial charges. Pending orders cannot submit. The scheduled importer revisits up to 25 eligible AFN drafts per retry batch even when Amazon's order status is unchanged. The same timing applies if an order search rediscovers the draft. Draft age starts at ERPNext creation. Saving the draft or recording a failed retry resets the wait without extending the deadline.

- Before day 14, wait at least six hours since the last modification.
- From day 14 until day 45, wait at least 24 hours to allow for late shipment events.
- At 45 days, stop automatic retries and flag the draft in Amazon Failed Sync Record and Error Log. Previously reviewed drafts stay in review.

On an isolated bench, verify that a 15-day-old marked draft waits through hour 23, retries at hour 24 and can submit when the final shipment arrives on day 31. Leave a second draft incomplete and verify one review at day 45 with no further automatic requests. This window applies only to marked drafts. It does not expand order discovery or limit settlement matching.

Compare the Orders API, shipment events and draft before explicitly retrying a reviewed order with `AmazonRepository.create_sales_order(order, force_rebuild=True)`. This still runs the financial checks. New draft invoices must match the submitted order. Separate Fee JE orders retain their existing snapshot and journal validation.

#### Payments spanning multiple settlements

**Deployment requires a site migration.** The [Amazon AFN Settlement DocType](eseller_suite/eseller_suite/doctype/amazon_afn_settlement/amazon_afn_settlement.json) and [hourly long job](eseller_suite/hooks.py) ship together. Verify the migration and scheduled job before processing new reports. The existing Sales Order custom fields listed above are still required. The migration creates no historical settlement records. In the production updater, check the migration and backup plan for the batch.

On first import of a new report the worker stores each eligible order's signed merchandise principal, fulfillment, commission and net sale in the same transaction as the draft settlement journal. Capture failure rolls back that draft for retry. Only submitted journals contribute. Refunds, cancelled journals and repeat downloads do not add to the sale. A shipment can settle before the order becomes available for import. Its totals can wait under the Amazon order ID, but only an order with the matching new importer marker can use them. Existing unmarked orders and merchant-fulfilled orders keep the previous allocation workflow.

[The hourly worker](eseller_suite/eseller_suite/doctype/amazon_sp_api_settings/amazon_afn_settlements.py) selects up to 500 due Pending rows and independently inspects up to 100 due Partial rows per active settings record. It processes at most 25 orders with open advances. It loads cumulative submitted history only for the selected orders. Checked and Review rows stay available for audit and later comparisons. Each new report is due immediately, even when an earlier row is waiting. The normal four-report discovery limit still applies to downloading new settlements. There is no age or report limit on checking locally captured payments once both the settlement and invoice have been submitted.

The shared FBA customer can have unrelated advances. Automatic draft invoices for marked orders exclude customer-wide advance selection. The settlement worker uses ERPNext reconciliation on matching, unreferenced customer sale credits only. Before applying a credit it locks the journal, invoice, order and sale rows, verifies the exact source documents, party, account, currency and remaining report amount, and caps the allocation at the live outstanding balance. The existing exchange difference rules apply. Excess stays unapplied. Ambiguous links, duplicate reports and unexpected advances require review. Transient errors remain pending. No new payout or historical repair is created.

Accounts Managers and System Managers can inspect Amazon AFN Settlement. Each row records the result for that report.

- **Pending** waits for submission or the next retry.
- **Partial** means cumulative principal is still below the order's merchandise value before discounts. The worker can apply a partial payment without raising a missing-fee alert. A later report prompts another comparison. An overdue partial result raises an Error Log alert without reapplying payments.
- **Checked** means the cumulative fee comparison passed. For 5315-02 and 5315-03, the worker compares signed sale fees across all captured submitted reports with invoice charges and the linked separate fee journal, using the order conversion rate for company-currency journal rows. The tolerance is 0.01. This status does not certify that the invoice is paid.
- **Review** flags an exception. Check **Amazon AFN Settlement Fee Review** in Error Log for order and report IDs. Compare all relevant reports and the invoice before making adjustments. A difference never creates an automatic fee correction. **Amazon AFN Fee Check Failed** indicates the batch needs another attempt.

#### Monitoring AFN reconciliation in Error Log

Search for **Amazon AFN** in Error Log. The [alert handlers](eseller_suite/eseller_suite/doctype/amazon_sp_api_settings/amazon_afn_alerts.py) include the cause, relevant document links and next steps. Settlement alerts include signed report totals, invoice balances and, for fee differences, the account, cumulative Amazon amount, invoice amount, fee journal amount and remaining difference. Verify existing allocations before taking action.

- **Order Review** and **Invoice Review** surface new AFN finance reviews and new or changed invoice failures. Check the linked failure record and source documents.
- **Settlement Fee Review** reports a confirmed exception immediately. Transient worker exceptions stay eligible for retry and escalate on the third consecutive matching failure.
- **Settlement Pending** flags missing orders, invoices or unsubmitted journals after 14 days. An active marked draft can wait until its 45-day review. Waiting rows rotate through the queue. Older waits retry at six-hour intervals.
- **Settlement Partial** flags an incomplete order after 45 days without a further submitted report. The worker checks overdue partial rows daily and leaves the original payments intact.
- **Configuration Review**, **Reconciliation Backlog**, **Reconciliation Slow** and **Fee Check Failed** cover missing Sales Order fields, eligible work at least 24 hours overdue in the selected batch, a batch taking at least 15 minutes and worker exceptions. Monitor scheduler availability separately. A stopped job cannot report its own absence.

The private [Amazon AFN Alert State](eseller_suite/eseller_suite/doctype/amazon_afn_alert_state/amazon_afn_alert_state.json) table stores hashes and retry counts for worker alerts. Unchanged alerts stay suppressed apart from the escalation above. Changed evidence or a recurrence after observed recovery can raise a new alert. Removing Error Log entries does not reset suppression.

Migration adds the hidden `next_check` field, the alert state table, the `afn_due` index on Amazon AFN Settlement and `afn_order_lookup` indexes on Sales Order and Sales Invoice. Allow time for index creation on large sites. Open rows without a due date are eligible on the first pass. No closed history is enrolled or repaired. Verify indexes, the hourly long job and the backup plan before rollout.

On an isolated bench, use EXPLAIN on the due query with a large Checked history. Confirm indexed selection, rotation past 500 waiting rows and the separate Partial limit. Verify a missing invoice at days 13 and 14, a held draft at days 44 and 45, a stale split settlement and recovery when a later report arrives. Check that repeated alerts stay quiet, a changed mismatch logs the new amounts and a recurring worker failure alerts after recovery.

On an isolated bench, split a 6,000 sale across two reports with principal 3,000, fulfillment −400 and commission −450 each. Settle the first before the invoice exists and move it outside the four latest reports. Submit the invoice for 4,300. Verify one 2,150 payment and a Partial result. Submit the second report and verify zero outstanding, a Checked result and no fee alert. Repeat the job and check that no second allocation occurs. Repeat with a prior payment, excess advance, duplicate report, mismatched currency and a cancelled journal.

On an isolated bench, import a shipped 20-unit order for USD 6,929 with only ten posted units. Confirm a draft and no invoice. Add the other ten events without a status change and retry with USD 908.40 fulfillment and USD 1,039.40 commission in total. Expect one invoice for USD 4,981.20. Repeat with multiple SKUs, a missing page, a promotion, a replacement, a separate fee journal, a late fee and an unmarked draft. Check that a fee discrepancy logs a review while the settlement amount stays unchanged.

### Amazon tax accounts

New orders and refund credit notes use the same company-specific mapping in `amazon_tax_accounts.py`. Under **2115 – Amazon Sales Tax Payable**, use active USD liability ledgers with these account numbers and names. Enter the number separately from Account Name. ERPNext supplies the company suffix.

| Account number | Account Name | Case Club setup |
| --- | --- | --- |
| 2115-01 | Amazon Tax | Existing |
| 2115-02 | Amazon MarketplaceFacilitatorTax-Principal | Existing |
| 2115-03 | Amazon GiftWrapTax | Existing |
| 2115-04 | Amazon ShippingTax | Existing |
| 2115-05 | Amazon LowValueGoodsTax-Principal | Add |
| 2115-06 | Amazon LowValueGoodsTax-Shipping | Add |
| 2115-07 | Amazon MarketplaceFacilitatorTax-Other | Add |
| 2115-08 | Amazon MarketplaceFacilitatorTax-Shipping | Add |
| 2115-09 | Amazon MarketplaceFacilitatorVAT-Principal | Add |
| 2115-10 | Amazon MarketplaceFacilitatorVAT-Shipping | Add |

Keep 5315-20 through 5315-25 for historical records. Create the six new ledgers between import runs, with the updated code active before imports resume. Older workers select accounts by name and can encounter both ledgers. There is no migration, balance transfer or reposting. A new refund uses the liability mapping even if the original sale predates rollout. Historical MFN repair skips differences involving these six new ledgers.

The order importer and credit note worker verify only the accounts a transaction uses. Missing, duplicate, disabled or misconfigured accounts and unrecognized tax or withholding labels defer the affected order or refund. Check **Amazon Tax Account Review** or **Amazon Settlement Refund Blocked** in Error Log. After correcting setup, retry the affected order from Amazon Failed Sync Record or let the settlement retry the refund. The separate MarketplaceFacilitatorRegulatoryFee-Principal credit keeps its existing regulatory fee account.

For regression review on an isolated bench, leave both the old and new ledgers present. Import an order with ShippingTax and MarketplaceFacilitatorTax-Shipping, then refund it. Verify opposite signed amounts in 2115-04 and 2115-08 on each document, unchanged totals and no new 5315-23 posting. Disable 2115-08 on the bench and confirm that this order defers while unrelated orders continue. Repeat with an unfamiliar withholding label and verify no expense account is created.

### Settlement fee classification

On the first pass, `amazon_process_settlement_report.py` uses `amazon_settlement_fees.py` to assign each row once. Orders, refunds and their retrocharges with an order ID stay in the receivable calculation. This includes shipping chargebacks and refund commissions. Refund retrocharges also participate in late allocation and AFN debit identification.

| Report detail | Posting |
| --- | --- |
| Monthly storage, inbound placement, removal return, disposal and liquidation brokerage | Existing Amazon SP API Settings links for each fee |
| Liquidations / ItemPrice / Principal | 4232 Amazon Liquidation Proceeds (income) |
| CAD FBAFees / FBA Inventory Storage Fee / Tax on Fee - General Sales and Use Tax | Configured monthly storage fee account (5315-13 at Case Club) |
| Non-apparel and non-shoe customer returns processing by ASIN and period | 5315-29 Amazon Return Rate Adjustment |
| Subscription Fee | 5315-30 Amazon Subscription Fee |
| Inbound Defect Fee for shipments delivered to the wrong location | 5315-31 Amazon Inbound Defect Fee |
| Inbound Transportation Fee, including adjustments and reversals | Configured inbound transportation account |
| FBA Long Term Storage Fee (Base or Base fee) | Configured storage renewal billing account, shared with StorageRenewalBilling |
| COMPENSATED_CLAWBACK | Configured compensated clawback account, with 5315-17 Amazon Compensated-Clawback as fallback |
| Other inventory reimbursements and their reversals | Configured reimbursement account |

The processor recognizes specific FBAFees amount types with Base or Base fee descriptions, including removal IDs that resemble customer orders. Legacy fee descriptions retain the customer order ID guard. Fee credits reverse the same expense. For adjustments, reversals and wrong-location fees, the processor checks the other-transaction row against the expected amount type and description. Other defect reasons remain visible for review.

For new settlements, create **4232 – Amazon Liquidation Proceeds** under **4200 – Indirect Income** in Case Club. Enter `4232` as the account number and `Amazon Liquidation Proceeds` as the name. Use an active USD income ledger with Is Group unchecked. ERPNext supplies the company suffix. Positive proceeds credit this ledger and reversals debit it. Brokerage stays separate on 5315-19. Missing, duplicate or invalid setup leaves the proceeds in miscellaneous for review. The CAD rule treats the specified seller storage tax as a nonrecoverable expense. It does not apply to other fee taxes or buyer taxes.

Numbered expense lookups require the matching account name and an enabled, non-group USD expense account in the settlement company. They never create accounts. Before rollout, check these ledgers and the links in Amazon SP API Settings. To group long-term and monthly storage under 5315-13, point both storage renewal billing and storage fee to that account. No new custom fields are required.

Review **Amazon Settlement Fee Review** in Error Log for missing mappings, unknown activity or a nonzero miscellaneous balance. It summarizes up to 20 groups per report, including rows without order IDs and offsetting unknowns. A one-cent CAD or MXN conversion difference goes to the configured Round Off account (5212 at Case Club) only when all rows are classified and the source amounts and posting totals both match the payout in the original currency. It counts toward the USD 1.00 rounding limit. All other residuals stay in miscellaneous for review. These rules run only when creating a new settlement journal. There is no migration, backfill or reclassification of existing drafts or submitted documents.

On an isolated bench, verify a USD 3.91 liquidation credit and a USD 1.29 brokerage charge post separately. Disable 4232 and check for a fee review and the credit in miscellaneous. Check a CAD 0.19 storage tax and its reversal against 5315-13. Verify both signs of a one-cent conversion difference against Round Off. Repeat with a payout mismatch or offsetting unknowns and confirm the warning remains.

For regression review, reconcile a new report against the payout in an isolated bench. Check that both fee formats use the same ledger, reversals reduce expenses, and a fully mapped USD report has no miscellaneous line. Check that a wrong-location charge reaches 5315-31 and that a missing defect account leaves only that charge for review. Repeat the report to verify that late allocation creates no second settlement journal.

### Amazon refund credit notes

For new credit notes, the first settlement pass and late allocation use the same checks. Only merchandise Principal rows determine the returned product amount and quantity. Amazon Tax and MarketplaceFacilitatorTax-Principal post separately to their existing company ledgers (2115-01 and 2115-02 at Case Club). Shipping, VAT, low-value goods tax, commissions and other signed charges stay separate, including offsets without a SKU. Missing tax or VAT ledgers require review. The worker does not create a tax ledger under fees.

New refunds reverse Amazon `Shipping` and `ShippingCharge` on **5315-01 Amazon ShippingCharge**, including refunds against older sales. The worker requires one active USD expense ledger with that number and name for the invoice company. If the original invoice identifies a different shipping account or the ledger fails validation, the refund waits for review. Keep the unnumbered `Amazon SHIPPING` account for historical postings. Existing credit notes stay unchanged.

On an isolated bench, refund a sale with a 47.44 shipping charge and a −47.44 chargeback. Verify −47.44 on 5315-01 and +47.44 on 5315-09, with no change to the refund total. Repeat with shipping tax, a promotion and a retry. Confirm a conflicting original shipping account blocks only that refund.

The worker uses the quantity on merchandise rows, preferring quantity-refunded over quantity-purchased. If omitted, it can use a full return, an exact unit count at the billed rate, or a partial refund of one billed unit. Ambiguous quantities and unmatched items require review. A partial monetary refund reduces the unit rate. When cents cannot divide evenly across units, two lines share the total (for example, two units at 33.33 and one at 33.34). These financial returns do not move stock.

The maximum difference is **0.01 in the invoice currency** (USD, CAD or MXN) per SKU, charge account, merchandise total and credit note total. The worker checks ERPNext's calculated values before submission and verifies them again before commit. The separate USD 1.00 journal rounding limit cannot override this check.

Check **Amazon Settlement Refund Blocked** in Error Log for the order, invoice, report and reason. Compare Amazon's signed refund rows with the original invoice and account mappings. The affected credit note stays unposted and the refund debit remains available for late allocation. Other orders can continue. A retry reuses the report's submitted credit note. No historical rebuild, migration or new fields are required.

For regression review in an isolated bench, refund a 100.00 item with a −8.00 tax and +8.00 facilitator offset. Confirm one returned unit, −100.00 merchandise, both tax entries and a −100.00 grand total. Repeat with no SKU on the offset, a partial and a multi-item refund, and a separate-fee invoice. Check both signs of 0.01 and 0.02 differences, a balanced total with a missing offset, and a retry with another open credit for the same order.

### Settlement rounding safeguard

The Amazon settlement worker allows up to **USD 1.00 per journal** across draft creation and final submission. It counts existing Round Off debits and credits by absolute value, plus the proposed adjustment in company currency. The limit also applies to balanced drafts awaiting submission. Ordinary Amazon fees and the miscellaneous fee balance are separate from rounding.

If the limit is exceeded, check **Amazon Settlement Rounding Blocked** in Error Log for the report ID, stage, amounts and any draft ID. The worker skips draft creation or rolls back finalization and leaves the existing draft unsubmitted. Reconcile the Amazon payout, refunds, fees and currency conversions before retrying. Scheduled processing may retry the report. Submitted journals remain unchanged.

In an isolated bench, check both signs at $1.00 and $1.01, a balanced draft with a large Round Off entry, and a $0.75 draft adjustment followed by a $0.26 exchange adjustment. Verify blocked cases leave an Error Log record and no submitted settlement.

## Configuration Tips
- **Timezones**: Set your system's timezone in ERPNext (System Settings > Time Zone) to match your business (e.g., 'America/New_York').
- **API Rate Limits**: Scripts include sleeps to avoid throttling; adjust if needed.
- **Currencies**: Ensure exchange rates are set in ERPNext for USD/CAD/MXN.
- **Warehouses**: Define FBA, inbound, and staging warehouses in settings.

## Known Issues & Limitations
- Requires "Inventory" role in Amazon SP-API for FBA sync.
- No support for installing additional packages (uses ERPNext's env).
- Tested on North American marketplaces; may need tweaks for others.
- If reports are encrypted, ensure `pycryptodome` is available.
- Setup does not install all required custom fields within the UI

## Contributing
Contributions are welcome! Fork this repo, make changes, and submit a pull request. Focus on:
- Adding support for more marketplaces or report types.
- Improving error handling or performance.
- Documentation updates.

Please follow the original repo's coding style and include tests.

## Credits
- Original repository: [efeone/eseller_suite](https://github.com/efeone/eseller_suite) by efeone.
- Built on ERPNext framework.
- Thanks to the ERPNext community for core utilities like exchange rate handling.

## License
This project is licensed under the GNU General Public License v3 (GPLv3). See the [LICENSE](LICENSE) file for details.
