# 0006: Store opportunity values in transaction currency with an exchange rate

**Status:** accepted · **Date:** 20/12/2026

## Context

Accounts in Ireland, Europe and the US are quoted from EUR and USD price lists, and a won opportunity's value comes from its accepted quote. The first version of the `opportunity` contract had money columns but no currency, so pipeline value in the dashboard would have added GBP, EUR and USD together without anyone noticing.

## Options

1. **Price every opportunity in GBP.** Simplest, but the opportunity and quote totals would no longer agree for non-UK deals, and it hides a problem every multinational CRM has.
2. **Add a currency code and exchange rate to `opportunity`**, the way Dynamics does with `transactioncurrencyid` and `exchangerate`, and convert to GBP in the silver layer.
3. **Add only a currency code**, and convert in dbt using a separate exchange-rate table (a seed) joined on date.

## Decision

Option 2. `transactioncurrencyid` holds the ISO code, and `exchangerate` holds units of transaction currency per 1 GBP, captured when the deal is created and fixed for its life. In silver I'll derive `*_gbp` columns as `value / exchangerate` and keep the original currency columns alongside.

In real Dynamics, `transactioncurrencyid` is a lookup to a currency record. I store the ISO code directly to keep the source simple. Staging would map a GUID to a code with one join if it ever needed to.

## Consequences

- Gold facts can report in GBP (for totals) and in transaction currency (for what the customer actually signed).
- Using the rate captured on the record means historical values don't move when exchange rates change. That's how finance usually wants booked deals reported. A rate table (option 3) would be the next step if I wanted to revalue the open pipeline at today's rates.
- The CPQ side has no exchange rate of its own. Quote values are converted using the parent opportunity's rate, which is fine because they always share a currency (a tested generator rule).
