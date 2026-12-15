# Benchmark results

- Date: 2026-12-10
- Kasal commit: 5729ab267
- LLM endpoint: databricks-claude-sonnet-4-5
- Kind of run: offline model definition, LLM translation on (databricks-claude-sonnet-4-5), not deployed, not reconciled

`n/a` means the run did not produce the number. It is not zero.

Business measures leave out the classes `display` (text built for the page) and `selected_value` (a slicer reader): a metric view cannot hold them as a number. The business figures come first; the gate judges the all-measures figures.

| Model | Business measures | Translated | Share | At or above 90 % | Share at the bar | All measures | Translated | Compared | At or above 90 % | Share at the bar | Cells compared | Cells matching | Run time | Exact | Stated difference | Business exact | Business stated difference | Approximated | Business approximated | Approximated at or above 90 % |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| example_sales | 9 | 9 | 100 % | n/a | n/a | 9 | 9 | n/a | n/a | n/a | n/a | n/a | 20.1 s | 7 | 2 | 7 | 2 | 0 | 0 | n/a |
| sales_returns_sample | 47 | 23 | 48.9 % | n/a | n/a | 58 | 23 | n/a | n/a | n/a | n/a | n/a | 127.3 s | 8 | 12 | 8 | 12 | 3 | 3 | n/a |

## example_sales: measures by class

| Class | Business | In scope | Translated | At or above 90 % |
|---|---|---|---|---|
| aggregate | yes | 3 | 3 | n/a |
| arithmetic | yes | 3 | 3 | n/a |
| cross_fact | yes | 1 | 1 | n/a |
| time_intelligence | yes | 2 | 2 | n/a |

## sales_returns_sample: measures by class

| Class | Business | In scope | Translated | At or above 90 % |
|---|---|---|---|---|
| arithmetic | yes | 20 | 11 | n/a |
| calculate_filter | yes | 4 | 4 | n/a |
| context_removal | yes | 4 | 2 | n/a |
| rank | yes | 4 | 0 | n/a |
| time_intelligence | yes | 4 | 4 | n/a |
| what_if | yes | 11 | 2 | n/a |
| display | no | 10 | 0 | n/a |
| selected_value | no | 1 | 0 | n/a |

## sales_returns_sample: untranslated measures

| Measure | Class | Reason |
|---|---|---|
| Product Top N | rank | LLM declined [display_layer] — display/formatting only — not a data measure; needs ISFILTERED / a selection test on Product hierarchy level (Product[Product], Product[Segment], Product[Category]) (no  |
| Product Sales Top 3 | arithmetic | LLM declined [display_layer] — display/formatting only — not a data measure; needs the measure [[Product Top N]] ([Product Top N] has no translation in this view); Depends on [Product Top N] which is  |
| Product Sales Other | arithmetic | LLM declined [display_layer] — display/formatting only — not a data measure; needs the measure [[Product Top N]] ([Product Top N] has no translation in this view); Depends on [Product Top N] which is  |
| Store Top N | rank | LLM declined [unsupported] — no UC metric-view equivalent; needs ROW_NUMBER() OVER (ORDER BY net_sales DESC) precompute in source view; RANKX is a top-N row selection; metric views do not support inli |
| Store Sales Other | arithmetic | LLM declined [display_layer] — display/formatting only — not a data measure; needs the measure [[Store Top N]] ([Store Top N] has no translation in this view); Depends on [Store Top N] which is not av |
| Store Sales Top 3 | arithmetic | LLM declined [display_layer] — display/formatting only — not a data measure; needs the measure [[Store Top N]] ([Store Top N] has no translation in this view); Depends on [Store Top N] which is not av |
| Net Sales Indicator | display | FORMAT function (display-only) |
| Units Sold Indicator | display | FORMAT function (display-only) |
| Returns Indicator | display | FORMAT function (display-only) |
| ProductR Top N | rank | LLM declined [display_layer] — display/formatting only — not a data measure; needs ISFILTERED / a selection test on Product hierarchy level (Product[Product], Product[Segment], Product[Category]) (no  |
| Product Returns Other | arithmetic | LLM declined [display_layer] — display/formatting only — not a data measure; needs the measure [[ProductR Top N]] ([ProductR Top N] has no translation in this view); Depends on [ProductR Top N] which  |
| Product Returns Top 3 | arithmetic | LLM declined [display_layer] — display/formatting only — not a data measure; needs the measure [[ProductR Top N]] ([ProductR Top N] has no translation in this view); Depends on [ProductR Top N] which  |
| StoreR Top N | rank | LLM declined [unsupported] — no UC metric-view equivalent; needs ROW_NUMBER() OVER (ORDER BY returns DESC) precompute in source view; RANKX is a top-N row selection; metric views do not support inline |
| Store Returns Other | arithmetic | LLM declined [display_layer] — display/formatting only — not a data measure; needs the measure [[StoreR Top N]] ([StoreR Top N] has no translation in this view); Depends on [StoreR Top N] which is not |
| Returns Sales Top 3 | arithmetic | LLM declined [display_layer] — display/formatting only — not a data measure; needs the measure [[StoreR Top N]] ([StoreR Top N] has no translation in this view); Depends on [StoreR Top N] which is not |
| Units Returned Indicator | display | FORMAT function (display-only) |
| % Return Rate Value | selected_value | SELECTEDVALUE of what-if parameter % Return Rate[% Return Rate]: no value. Set the what_if_values option, e.g. {"% Return Rate": <number>} |
| WIF Units Returned | what_if | LLM declined [unsupported] — no UC metric-view equivalent; needs the measure [WIF Units Returned Average] ([WIF Units Returned Average] has no translation in this view); Cannot translate: depends on [ |
| WIF Units Returned Average | what_if | LLM declined [architecture_change] — needs a source-model change (not expressible as-is); needs the measure [WIF Units Returned Difference] ([WIF Units Returned Difference] has no translation in this  |
| WIF Units Returned Difference | what_if | LLM declined [unsupported] — no UC metric-view equivalent; needs the measure [wif units returned_2] ([wif units returned_2] has no translation in this view); Required measure [WIF Units Returned_2] ha |
| WIF Units Returned_2 | what_if | LLM declined [architecture_change] — needs a source-model change (not expressible as-is); needs the measure [WIF Adjusted Units Returned]; Cannot translate: depends on [WIF Adjusted Units Returned] wh |
| WIF Adjusted Units Returned | what_if | LLM declined [architecture_change] — needs a source-model change (not expressible as-is); needs a parameter, '% Return Rate'[% Return Rate Value] (no parameter of this view reads '% Return Rate'[% Ret |
| WIF Adjusted Net Sales | what_if | LLM declined [architecture_change] — needs a source-model change (not expressible as-is); needs a parameter, '% Return Rate'[% Return Rate Value] (no parameter of this view reads '% Return Rate'[% Ret |
| WIF Profit | what_if | LLM declined [composed] — depends on other measures that must be defined first; needs the measure [[WIF Adjusted Net Sales]] ([WIF Adjusted Net Sales] has no translation in this view); Depends on [WIF |
| WIF Same | what_if | LLM declined [display_layer] — display/formatting only — not a data measure; needs the measure [% Return Rate Value] ([% Return Rate Value] has no translation in this view); [% Return Rate Value] has  |
| WIF Forecast | what_if | LLM declined [unsupported] — no UC metric-view equivalent; needs the measure [wif profit] ([wif profit] has no translation in this view); Measure [WIF Profit] is not available in the translated measur |
| WIF Total Forecast | context_removal | LLM declined [architecture_change] — needs a source-model change (not expressible as-is); needs the measure [WIF Forecast] ([WIF Forecast] has no translation in this view); Cannot translate without th |
| WIF Total Profit | context_removal | LLM declined [unsupported] — no UC metric-view equivalent; needs the measure [wif profit] ([wif profit] has no translation in this view); Measure [WIF Profit] is not available in the translated measur |
| Net Sales Label | display | FORMAT function (display-only) |
| WIF Profit Difference | arithmetic | LLM declined [architecture_change] — needs a source-model change (not expressible as-is); needs the measure [WIF Forecast] ([WIF Forecast] has no translation in this view); Cannot translate without th |
| Profit Indicator | display | FORMAT function (display-only) |
| Association | display | LLM declined [display_layer] — display/formatting only — not a data measure; needs text or formatting ([Product Top N]); Display-layer text manipulation (CONCATENATE + VALUE) — not a numeric aggregati |
| Info Tooltip | display | LLM declined [display_layer] — display/formatting only — not a data measure; needs text or formatting (Info Tooltip (literal string)); Literal string for tooltip/image link — display-layer element, no |
| Lift Label | display | FORMAT function (display-only) |
| Info Tooltip 2 | display | LLM declined [display_layer] — display/formatting only — not a data measure; needs text or formatting (Info Tooltip 2 (literal string)); Literal string for tooltip/image link — display-layer element,  |
