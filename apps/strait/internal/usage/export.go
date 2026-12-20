package usage

import (
	"bytes"
	"context"
	"encoding/csv"
	"errors"
	"fmt"
	"strconv"
	"time"
	"unicode"

	"strait/internal/domain"
	"strait/internal/publicid"
)

const microPerUnit = 1_000_000

const (
	maxUsageExportPeriod       = 370 * 24 * time.Hour
	maxUsageExportRows         = 10_000
	maxUsageExportQueryTimeout = 15 * time.Second
)

var (
	ErrUsageExportTooLarge          = errors.New("usage export exceeds maximum row limit")
	ErrUsageExportRequiresBoundedDB = errors.New("usage export requires bounded usage query support")
)

type boundedOrgCostPeriodStore interface {
	GetOrgCostForPeriodLimited(ctx context.Context, orgID string, from, to time.Time, limit int) ([]CostRecord, error)
}

// ExportPeriod defines the time range for a usage export.
type ExportPeriod struct {
	From time.Time
	To   time.Time
}

// ExportCSV generates a CSV export of usage data for an org over the given period.
// The CSV columns are: date, project, runs, orchestration_cost_usd, total_usd,
// reported_cost_usd. reported_cost_usd is what runs reported and is not part of total_usd.
func ExportCSV(ctx context.Context, store CostStore, orgID string, period ExportPeriod) ([]byte, error) {
	if err := validateExportPeriod(period); err != nil {
		return nil, err
	}
	records, err := getUsageRecordsForExport(ctx, store, orgID, period)
	if err != nil {
		return nil, fmt.Errorf("getting usage records for export: %w", err)
	}

	var buf bytes.Buffer
	w := csv.NewWriter(&buf)

	// Write header.
	header := []string{"date", "project", "runs", "orchestration_cost_usd", "total_usd", "reported_cost_usd"}
	if err := w.Write(header); err != nil {
		return nil, fmt.Errorf("writing CSV header: %w", err)
	}

	for i := range records {
		r := &records[i]
		row := []string{
			r.PeriodDate.Format("2006-01-02"),
			escapeCSVFormulaCell(publicid.Encode(domain.IDPrefixProject, r.ProjectID)),
			strconv.FormatInt(r.RunsCount, 10),
			microToUSDString(r.ComputeCostMicro),
			microToUSDString(r.ComputeCostMicro),
			microToUSDString(r.ReportedCostMicro),
		}
		if err := w.Write(row); err != nil {
			return nil, fmt.Errorf("writing CSV row: %w", err)
		}
	}

	w.Flush()
	if err := w.Error(); err != nil {
		return nil, fmt.Errorf("flushing CSV writer: %w", err)
	}

	return buf.Bytes(), nil
}

func validateExportPeriod(period ExportPeriod) error {
	if period.From.IsZero() || period.To.IsZero() {
		return errors.New("usage export period requires from and to")
	}
	if period.To.Before(period.From) {
		return errors.New("usage export period to must be on or after from")
	}
	if period.To.Sub(period.From) > maxUsageExportPeriod {
		return fmt.Errorf("usage export period cannot exceed %d days", int(maxUsageExportPeriod/oneDay))
	}
	return nil
}

func getUsageRecordsForExport(ctx context.Context, store CostStore, orgID string, period ExportPeriod) ([]CostRecord, error) {
	boundedStore, ok := store.(boundedOrgCostPeriodStore)
	if !ok {
		return nil, ErrUsageExportRequiresBoundedDB
	}

	queryCtx, cancel := context.WithTimeout(ctx, maxUsageExportQueryTimeout)
	defer cancel()

	records, err := boundedStore.GetOrgCostForPeriodLimited(queryCtx, orgID, period.From, period.To, maxUsageExportRows+1)
	if err != nil {
		return nil, err
	}
	if len(records) > maxUsageExportRows {
		return nil, fmt.Errorf("%w: max %d rows", ErrUsageExportTooLarge, maxUsageExportRows)
	}
	return records, nil
}

func escapeCSVFormulaCell(value string) string {
	if value == "" {
		return value
	}
	switch value[0] {
	case '\t', '\r', '\n', '\x00':
		return "'" + value
	}
	for _, r := range value {
		if unicode.Is(unicode.Cf, r) || unicode.IsMark(r) ||
			unicode.IsSpace(r) || unicode.IsControl(r) {
			continue
		}
		switch r {
		case '=', '+', '-', '@':
			return "'" + value
		}
		return value
	}
	return value
}

func microToUSDString(micro int64) string {
	return fmt.Sprintf("%.6f", float64(micro)/microPerUnit)
}
