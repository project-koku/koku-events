package inventory

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"time"

	"github.com/jackc/pgx/v5"
)

// QueryExportDirtyDates discovers all UTC usage dates that have cost_entries
// created after since (or all dates when since is nil), unioned with the
// {yesterday_utc, today_utc} safety floor, inside a single REPEATABLE READ
// read-only snapshot (G1 / D9).
func (s *Store) QueryExportDirtyDates(ctx context.Context, since *time.Time, tenantID string) (*ExportDirtyDatesResult, error) {
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{
		IsoLevel:   pgx.RepeatableRead,
		AccessMode: pgx.ReadOnly,
	})
	if err != nil {
		return nil, fmt.Errorf("begin export dirty-dates tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	var maxCreatedAt *time.Time
	var dbNow time.Time
	if err := tx.QueryRow(ctx, `
		SELECT MAX(created_at), NOW()
		FROM cost_entries
		WHERE ($1 = '' OR tenant_id = $1)
	`, tenantID).Scan(&maxCreatedAt, &dbNow); err != nil {
		return nil, fmt.Errorf("query export watermark: %w", err)
	}

	watermark := dbNow.UTC()
	if maxCreatedAt != nil {
		watermark = maxCreatedAt.UTC()
	} else if since != nil {
		watermark = since.UTC()
	}
	if since != nil && since.UTC().After(watermark) {
		watermark = since.UTC()
	}

	rows, err := tx.Query(ctx, `
		SELECT DISTINCT (period_start AT TIME ZONE 'UTC')::date::text
		FROM cost_entries
		WHERE ($1::timestamptz IS NULL OR created_at > $1)
		  AND ($2 = '' OR tenant_id = $2)
		ORDER BY 1
	`, since, tenantID)
	if err != nil {
		return nil, fmt.Errorf("query dirty dates: %w", err)
	}
	defer rows.Close()

	dateSet := make(map[string]struct{})
	for rows.Next() {
		var d string
		if err := rows.Scan(&d); err != nil {
			return nil, fmt.Errorf("scan dirty date: %w", err)
		}
		if d != "" {
			dateSet[d] = struct{}{}
		}
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate dirty dates: %w", err)
	}

	nowUTC := dbNow.UTC()
	dateSet[nowUTC.AddDate(0, 0, -1).Format("2006-01-02")] = struct{}{}
	dateSet[nowUTC.Format("2006-01-02")] = struct{}{}

	dates := make([]string, 0, len(dateSet))
	for d := range dateSet {
		dates = append(dates, d)
	}
	sort.Strings(dates)

	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("commit export dirty-dates tx: %w", err)
	}

	return &ExportDirtyDatesResult{
		Watermark: watermark,
		Dates:     dates,
	}, nil
}

// QueryExportDailyRollups returns complete UTC-day rollup rows for the
// requested dates, optionally filtered by tenantID. It bounds the scan on
// cost_entries.period_start (using idx_ce_period_tenant) and pre-aggregates
// per-day rows before joining inventory lookup tables so multi-million-row
// backfills stay fast. When includeUserID is false (EXPORT_INCLUDE_USER_ID=false,
// D15), per-user rows are collapsed with user_id set to NULL and user_id/user
// tags stripped.
func (s *Store) QueryExportDailyRollups(ctx context.Context, dates []string, tenantID string, includeUserID bool) ([]DailyCostRollupRow, error) {
	if len(dates) == 0 {
		return []DailyCostRollupRow{}, nil
	}

	var minDay, maxDay time.Time
	for i, d := range dates {
		parsed, err := time.Parse("2006-01-02", d)
		if err != nil {
			return nil, fmt.Errorf("invalid export date %q: %w", d, err)
		}
		parsed = parsed.UTC()
		if i == 0 || parsed.Before(minDay) {
			minDay = parsed
		}
		if i == 0 || parsed.After(maxDay) {
			maxDay = parsed
		}
	}
	rangeStart := minDay
	rangeEnd := maxDay.AddDate(0, 0, 1)

	userSelect := "NULLIF(ce.user_id, '') AS user_id"
	tagsExpr := `(
		CASE WHEN jsonb_typeof(it.labels) = 'object' THEN it.labels ELSE '{}'::jsonb END
		|| CASE WHEN jsonb_typeof(ip.labels) = 'object' THEN ip.labels ELSE '{}'::jsonb END
		|| CASE WHEN jsonb_typeof(ici.labels) = 'object' THEN ici.labels ELSE '{}'::jsonb END
		|| CASE WHEN jsonb_typeof(icl.labels) = 'object' THEN icl.labels ELSE '{}'::jsonb END
		|| CASE WHEN jsonb_typeof(ibm.labels) = 'object' THEN ibm.labels ELSE '{}'::jsonb END
		|| CASE WHEN jsonb_typeof(im.labels) = 'object' THEN im.labels ELSE '{}'::jsonb END
		|| d.me_dims
	)`
	orderBy := "ORDER BY d.usage_date, d.tenant_id, d.service, d.meter, d.resource_id NULLS FIRST, d.user_id NULLS FIRST"
	if !includeUserID {
		userSelect = "NULL::text AS user_id"
		tagsExpr = "(" + tagsExpr + " - 'user_id' - 'user')"
		orderBy = "ORDER BY d.usage_date, d.tenant_id, d.service, d.meter, d.resource_id NULLS FIRST"
	}

	query := fmt.Sprintf(`
		WITH ce_day AS (
			SELECT
				(ce.period_start AT TIME ZONE 'UTC')::date AS usage_date,
				ce.tenant_id,
				NULLIF(ce.project_id, '') AS project_id,
				%s,
				ce.resource_type AS service,
				ce.meter_name AS meter,
				NULLIF(ce.resource_id, '') AS resource_id,
				ce.rate_id,
				ce.currency,
				NULLIF(me.catalog_item, '') AS me_catalog_item,
				NULLIF(me.instance_type, '') AS me_instance_type,
				NULLIF(me.cluster_id, '') AS me_cluster_id,
				NULLIF(me.deployment, '') AS deployment,
				COALESCE(me.unit, '') AS unit,
				CASE WHEN jsonb_typeof(me.billing_dimensions) = 'object' THEN me.billing_dimensions ELSE '{}'::jsonb END AS me_dims,
				SUM(ce.metered_value) AS usage_amount,
				SUM(ce.cost_amount) AS cost_amount,
				COUNT(ce.id) AS entry_count
			FROM cost_entries ce
			LEFT JOIN metering_entries me ON me.id = ce.metering_entry_id
			WHERE ce.period_start >= $3
			  AND ce.period_start < $4
			  AND (ce.period_start AT TIME ZONE 'UTC')::date = ANY($1::date[])
			  AND ($2 = '' OR ce.tenant_id = $2)
			GROUP BY 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15
		)
		SELECT
			d.usage_date::text,
			d.tenant_id,
			NULLIF(COALESCE(it.name, ''), '') AS tenant_name,
			d.project_id,
			NULLIF(COALESCE(ip.name, ''), '') AS project_name,
			d.user_id,
			d.service,
			d.meter,
			NULLIF(COALESCE(d.me_catalog_item, NULLIF(ici.catalog_item, ''), NULLIF(ibm.catalog_item, ''), ''), '') AS catalog_item,
			NULLIF(COALESCE(d.me_instance_type, NULLIF(ici.instance_type, ''), ''), '') AS instance_type,
			d.resource_id,
			NULLIF(COALESCE(NULLIF(ici.name, ''), NULLIF(icl.name, ''), NULLIF(ibm.name, ''), NULLIF(im.name, ''), NULLIF(im.model_name, ''), ''), '') AS resource_name,
			NULLIF(COALESCE(d.me_cluster_id, NULLIF(ici.cluster_id, ''), NULLIF(icl.cluster_id, ''), CASE WHEN d.service IN ('cluster_order', 'cluster') THEN d.resource_id ELSE '' END, ''), '') AS cluster_id,
			d.deployment,
			COALESCE(NULLIF(r.cost_type, ''), 'Infrastructure') AS cost_type,
			SUM(d.usage_amount) AS usage_amount,
			d.unit,
			SUM(d.cost_amount) AS cost_amount,
			d.currency,
			%s AS tags,
			SUM(d.entry_count)::bigint AS entry_count
		FROM ce_day d
		LEFT JOIN rates r ON r.id = d.rate_id
		LEFT JOIN inventory_tenant it ON it.tenant_id = d.tenant_id
		LEFT JOIN inventory_project ip ON ip.project_id = d.project_id
		LEFT JOIN inventory_compute_instance ici
			ON d.service = 'compute_instance' AND ici.instance_id = d.resource_id
		LEFT JOIN inventory_cluster icl
			ON d.service IN ('cluster_order', 'cluster') AND icl.cluster_id = d.resource_id
		LEFT JOIN inventory_bare_metal_instance ibm
			ON d.service = 'bare_metal_instance' AND ibm.instance_id = d.resource_id
		LEFT JOIN inventory_model im
			ON d.service IN ('model_inference', 'model') AND (im.model_id = d.resource_id OR im.model_name = d.resource_id)
		GROUP BY
			d.usage_date, d.tenant_id, NULLIF(COALESCE(it.name, ''), ''),
			d.project_id, NULLIF(COALESCE(ip.name, ''), ''), d.user_id,
			d.service, d.meter,
			NULLIF(COALESCE(d.me_catalog_item, NULLIF(ici.catalog_item, ''), NULLIF(ibm.catalog_item, ''), ''), ''),
			NULLIF(COALESCE(d.me_instance_type, NULLIF(ici.instance_type, ''), ''), ''),
			d.resource_id,
			NULLIF(COALESCE(NULLIF(ici.name, ''), NULLIF(icl.name, ''), NULLIF(ibm.name, ''), NULLIF(im.name, ''), NULLIF(im.model_name, ''), ''), ''),
			NULLIF(COALESCE(d.me_cluster_id, NULLIF(ici.cluster_id, ''), NULLIF(icl.cluster_id, ''), CASE WHEN d.service IN ('cluster_order', 'cluster') THEN d.resource_id ELSE '' END, ''), ''),
			d.deployment, COALESCE(NULLIF(r.cost_type, ''), 'Infrastructure'),
			d.unit, d.currency, %s
		%s
	`, userSelect, tagsExpr, tagsExpr, orderBy)

	rows, err := s.db.Query(ctx, query, dates, tenantID, rangeStart, rangeEnd)
	if err != nil {
		return nil, fmt.Errorf("query daily cost rollups: %w", err)
	}
	defer rows.Close()

	results := make([]DailyCostRollupRow, 0)
	for rows.Next() {
		var r DailyCostRollupRow
		var tagsRaw []byte
		if err := rows.Scan(
			&r.UsageDate, &r.TenantID, &r.TenantName, &r.ProjectID, &r.ProjectName, &r.UserID,
			&r.Service, &r.Meter, &r.CatalogItem, &r.InstanceType, &r.ResourceID, &r.ResourceName,
			&r.ClusterID, &r.Deployment, &r.CostType, &r.UsageAmount, &r.Unit, &r.CostAmount,
			&r.Currency, &tagsRaw, &r.EntryCount,
		); err != nil {
			return nil, fmt.Errorf("scan daily cost rollup: %w", err)
		}
		r.Tags = decodeTagsMap(tagsRaw)
		results = append(results, r)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate daily cost rollups: %w", err)
	}
	return results, nil
}

func decodeTagsMap(raw []byte) map[string]string {
	tags := make(map[string]string)
	if len(raw) == 0 {
		return tags
	}
	var generic map[string]any
	if err := json.Unmarshal(raw, &generic); err != nil {
		return tags
	}
	for k, v := range generic {
		if v == nil {
			continue
		}
		switch typed := v.(type) {
		case string:
			tags[k] = typed
		default:
			if b, err := json.Marshal(typed); err == nil {
				tags[k] = string(b)
			} else {
				tags[k] = fmt.Sprint(typed)
			}
		}
	}
	return tags
}
