# Valor Weekly Forecasting — Plain-English Guide

**What it does:** predicts how many units of each SKU we'll normally sell over the next 10 weeks.

**Where it lives:** BigQuery, `valor-sales.valor_weekly_forecasting` (region `northamerica-northeast2`). dbt project, deployed as Cloud Run jobs.

---

## The process, in 8 steps

1. **Read the sales.** Shopify order lines (ordered, not fulfilled). Scope is a fixed list of brand categories in `dbt_project.yml`.
2. **Fill in stockout days (daily).** If a SKU was at zero inventory, real demand was higher than what sold. `fct_daily_sku_sales` estimates those days from the SKU's recent daily rate. Skipped for a SKU's first 12 weeks -- launch demand is too noisy to reconstruct.
3. **Roll up to weeks.** `fct_weekly_sku_sales` - Monday-start weeks, complete weeks only. Also trims freak spikes down to 3 × the SKU's typical (75th-percentile) week, so a launch surge doesn't become the new normal.
4. **Run 4 forecasts** on that weekly series: TimesFM, ARIMA_PLUS, Kalman (a separate Cloud Run job), and naive 4-week average as the benchmark to beat.
5. **Stack them together.** `forecast_results_unioned` - one table of all model outputs, with a single cap applied to every model (no weekly forecast above 3 × the SKU's typical week).
6. **Score them** (evaluation runs only).
7. **Pick a winner per SKU.** `forecast_model_winner` - fewest big weekly misses. A model only wins if it beats naive; otherwise the SKU keeps naive.
8. **Publish the number.** `forecasting_total` = the winner's forecast summed over 10 weeks, in units and cartons. `forecast_display` feeds the Tableau chart and Google Sheet - forecast input.

---

## `forecast_evaluation_weeks` (details) vs `forecast_evaluation` (summary)

 `_weeks` is the detail; the other is the summary built from it.

| | `forecast_evaluation_weeks` | `forecast_evaluation` |
|---|---|---|
| One row per | SKU × week × model | SKU × model |
| Rows for one SKU | ~4 per model (one per holdout week) | 1 per model |
| Contains | actual, predicted, error, was-it-a-big-miss flag | counts and averages of those |
| Answers | "how did TimesFM do on SKU X in week 3?" | "how did TimesFM do on SKU X overall?" |
| Used by | `forecast_evaluation` only, for detailed testing results | `forecast_model_winner`, for weekly new forecasting model selection|



 **`is_extreme_week`**: a week is a "big miss" if the forecast was off by more than 50%, or (when actual sales were zero) if the model predicted 5+ units. `forecast_evaluation` counts those into `n_extreme_weeks`, which is what decides the winner.

---

## Two run modes

| | production | evaluation |
|---|---|---|
| When | Mondays 8:00, automatic | manual, occasionally |
| Testing weeks | 0 | 10 |
|

Production **skips** the evaluation/winner models on purpose — rebuilding them with no holdout would wipe the winner mapping.

There's also **sku_refresh** (daily 9:00): refreshes SKU names only.

Run an evaluation:

```bash
gcloud run jobs execute valor-weekly-forecast-pipeline \
  --region=northamerica-northeast2 --project=valor-sales \
  --update-env-vars PIPELINE_MODE=evaluation --wait
# then run production again (or wait for Monday) to restore current forecasts
gcloud run jobs execute valor-weekly-forecast-pipeline \
  --region=northamerica-northeast2 --project=valor-sales --wait
```

---

## A SKU's life stages

| Age (complete weeks) | Where its number comes from |
|---|---|
| under 4 | simple run-rate projection (`bootstrap_weekly_avg`) |
| 4–19 | all models forecast it, but the total uses TimesFM (`fallback_model`) - too young to have been graded|
| ~20+ | graded, has a winner; that winner's forecast drives the total |

Two independent flags decide eligibility, and it helps to keep them apart:

- **`has_min_history`** — at least 4 complete weeks? *Is it old enough to model?*
- **`is_active`** — any observed sales in the last 9 **sellable** weeks? *Is it still selling?*

---

## Results

**For weekly forecasting:**

- `forecast_total_qty` — forecasting sheet input.
- `model_divergence` — do the four models agree? low / medium / high. 
- `winner_extreme_rate` — historically, how often even the best model missed badly on this SKU. High = this SKU is just hard to forecast.

**For evaluating models (after an evaluation run):**

- `n_extreme_weeks` — **the** metric. Fewest big misses wins: weed out the volatile.
- `total_abs_pct_err` — 1st tiebreaker: error on the 10-week total: of the safe models, the one gets the aggregate 10-week volume right
- `wape` — 2nd tiebreaker: weekly-shape accuracy: of the safe, volume-accurate models, the one traces the weekly shape best
- `coverage_rate` / `median_rel_interval_width` — health check on the model's confidence bands. **Not** used to pick winners.

`n_extreme_weeks` over `total_abs_pct_err`: we want the model that's steadily close every week (no need to be super accurate, but just don;t be extreme off), not one that's wildly off both ways and happens to net out right over 10 weeks.

---

## Settings

`dbt_project.yml` (need to redeploy for changes to take effect).

| var | now | what it does |
|---|---|---|
| `order_horizon_weeks` | 10 | length of the demand window |
| `forecast_holdout_weeks` | 10 | weeks held back for testing; 0 in production |
| `extreme_ape_threshold` | 0.5 | what counts as a big miss (50% off) |
| `output_cap_multiple` | 3 | ceiling on any weekly forecast (× SKU's typical week) |
| `input_winsor_multiple` | 3 | same ceiling, applied to training data |
| `launch_weeks` | 12 | no stockout fill-in during a SKU's first N weeks |
| `fallback_model` | timesfm_2_0 | used for SKUs too young to be graded |
| `forecasting_brand_category_list` | 27 keys | which products are in scope |

Changing scope: edit the list → `./deploy_pipeline.sh` → run an **evaluation** execution (new SKUs need winners) → run production.

---

## Deployment

| Piece | Schedule (Toronto) | Deploy with |
|---|---|---|
| `valor-daily-inventory-log` | daily 6:00 | `cloud_run/daily_stock_log/deploy.sh` |
| `valor-kalman-forecast` | triggered by the pipeline | `cloud_run/kalman_forecast/deploy.sh` |
| `valor-weekly-forecast-pipeline` | Mon 8:00 + daily 9:00 | `./deploy_pipeline.sh` |
| `valor-forecasting-docs` | manual | `./deploy_docs.sh` |

- Docs: <https://valor-forecasting-docs-456816746692.northamerica-northeast2.run.app>
- Tableau: <https://prod-ca-a.online.tableau.com/#/site/canadianventures/views/forecasting_model/weekly_display>


