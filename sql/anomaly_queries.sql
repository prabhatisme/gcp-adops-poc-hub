-- BigQuery Standard SQL. Bind as_of (DATE), cpa_multiplier (FLOAT64),
-- roas_floor (FLOAT64), and min_clicks (INT64). Set the job's default dataset.
WITH rollups AS (
    SELECT campaign_id, metric_date, spend_micros, conversions, clicks, revenue_micros,
        SUM(spend_micros) OVER prior_week AS previous_spend,
        SUM(conversions) OVER prior_week AS previous_conversions
    FROM campaign_daily_rollups
    WHERE metric_date BETWEEN DATE_SUB(@as_of, INTERVAL 7 DAY) AND @as_of
    WINDOW prior_week AS (
        PARTITION BY campaign_id ORDER BY UNIX_DATE(metric_date)
        RANGE BETWEEN 7 PRECEDING AND 1 PRECEDING
    )
), metrics AS (
    SELECT campaign_id, metric_date, clicks, conversions, spend_micros,
        1.0 * spend_micros / NULLIF(conversions, 0) / 1000000 AS cpa,
        1.0 * previous_spend / NULLIF(previous_conversions, 0) / 1000000 AS baseline_cpa,
        1.0 * revenue_micros / NULLIF(spend_micros, 0) AS roas
    FROM rollups
    WHERE metric_date = @as_of
), anomalies AS (
    SELECT campaign_id, metric_date, 'cpa_spike' AS kind, cpa AS observed,
        baseline_cpa * @cpa_multiplier AS threshold, baseline_cpa
    FROM metrics WHERE baseline_cpa > 0 AND cpa >= baseline_cpa * @cpa_multiplier
    UNION ALL
    SELECT campaign_id, metric_date, 'roas_floor', roas, @roas_floor, NULL
    FROM metrics WHERE roas < @roas_floor
    UNION ALL
    SELECT campaign_id, metric_date, 'tracking_dropoff', 1.0 * conversions, 0.0, NULL
    FROM metrics WHERE clicks >= @min_clicks AND conversions = 0
)
SELECT * FROM anomalies ORDER BY metric_date, campaign_id, kind
