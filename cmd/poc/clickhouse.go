package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	"github.com/shopspring/decimal"
)

const (
	defaultBatchRows  = 10_000
	defaultBatchBytes = 16 << 20
)

// ClickHouseConfig is filled from flags and environment variables.
// Password must come from the environment, never from a committed file.
type ClickHouseConfig struct {
	Addr        string
	User        string
	Password    string
	Database    string
	DialTimeout time.Duration
	BatchRows   int
	BatchBytes  int
}

type BatchResult struct {
	ID               int    `json:"id"`
	Rows             int    `json:"rows"`
	EstimatedBytes   int    `json:"estimated_bytes"`
	Status           string `json:"status"` // confirmed, failed, uncertain
	Error            string `json:"error,omitempty"`
	RetryRecommended bool   `json:"retry_recommended"`
}

type ClickHouseWriteResult struct {
	RunID           string        `json:"run_id"`
	Table           string        `json:"table"`
	ConfirmedRows   int           `json:"confirmed_rows"`
	Batches         []BatchResult `json:"batches"`
	DurationMS      int64         `json:"duration_ms"`
	RoundtripOK     bool          `json:"roundtrip_ok"`
	UncertainExists bool          `json:"uncertain_exists"`
}

func clickhouseOptions(cfg ClickHouseConfig) *clickhouse.Options {
	if cfg.DialTimeout == 0 {
		cfg.DialTimeout = 5 * time.Second
	}
	if cfg.User == "" {
		cfg.User = "default"
	}
	// Always open against the default database so the PoC can CREATE its
	// target database on a fresh server. Queries use fully-qualified names.
	return &clickhouse.Options{
		Addr: []string{cfg.Addr},
		Auth: clickhouse.Auth{
			Database: "default",
			Username: cfg.User,
			Password: cfg.Password,
		},
		DialTimeout:     cfg.DialTimeout,
		MaxOpenConns:    2,
		MaxIdleConns:    1,
		ConnMaxLifetime: 10 * time.Minute,
		ClientInfo: clickhouse.ClientInfo{
			Products: []struct {
				Name    string
				Version string
			}{
				{Name: "glass-etl-m0-poc", Version: "0.0.0-m0"},
			},
		},
	}
}

func OpenClickHouse(ctx context.Context, cfg ClickHouseConfig) (driver.Conn, error) {
	conn, err := clickhouse.Open(clickhouseOptions(cfg))
	if err != nil {
		return nil, opErr("sink.clickhouse", "open", err)
	}
	if err := conn.Ping(ctx); err != nil {
		_ = conn.Close()
		return nil, opErr("sink.clickhouse", "ping", err)
	}
	return conn, nil
}

func newRunID() string {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		return fmt.Sprintf("run-%d", time.Now().UnixNano())
	}
	return "run-" + hex.EncodeToString(b[:])
}

func estimateRowBytes(sku, runID string) int {
	// sku + int64 + Decimal(18,4) + run_id, plus a small native-protocol overhead.
	return len(sku) + len(runID) + 8 + 16 + 32
}

// BoundedBatchInsert writes rows with official PrepareBatch, flushing when the
// row or estimated-byte limit is reached. A failed Send/Flush is recorded as
// uncertain and is not retried automatically.
func BoundedBatchInsert(ctx context.Context, conn driver.Conn, table, runID string, rows []SalesRow, batchRows, batchBytes int) (*ClickHouseWriteResult, error) {
	const node = "sink.clickhouse"
	if batchRows <= 0 {
		batchRows = defaultBatchRows
	}
	if batchBytes <= 0 {
		batchBytes = defaultBatchBytes
	}
	t := startTimer()
	res := &ClickHouseWriteResult{RunID: runID, Table: table}

	insertSQL := fmt.Sprintf("INSERT INTO %s", table)
	batch, err := conn.PrepareBatch(ctx, insertSQL)
	if err != nil {
		return res, opErr(node, "prepare_batch", err)
	}
	defer batch.Close()

	inBatch := 0
	est := 0
	batchID := 1

	flush := func(final bool) error {
		if inBatch == 0 {
			if final {
				// Nothing left to send; Close will release the empty batch.
				return nil
			}
			return nil
		}
		br := BatchResult{ID: batchID, Rows: inBatch, EstimatedBytes: est, Status: "confirmed"}
		var sendErr error
		if final {
			sendErr = batch.Send()
		} else {
			sendErr = batch.Flush()
		}
		if sendErr != nil {
			// The server may have written the block even if the client did not
			// get a confirmation. Do not retry automatically.
			br.Status = "uncertain"
			br.Error = sendErr.Error()
			br.RetryRecommended = false
			res.Batches = append(res.Batches, br)
			res.UncertainExists = true
			return opErr(node, "batch_send", sendErr)
		}
		res.ConfirmedRows += inBatch
		res.Batches = append(res.Batches, br)
		batchID++
		inBatch = 0
		est = 0
		return nil
	}

	for _, row := range rows {
		if err := ctx.Err(); err != nil {
			_ = flush(false)
			return res, opErr(node, "canceled", err)
		}
		if err := batch.Append(row.SKU, row.Qty, row.Amount, runID); err != nil {
			return res, opErr(node, "batch_append", err)
		}
		inBatch++
		est += estimateRowBytes(row.SKU, runID)
		if inBatch >= batchRows || est >= batchBytes {
			if err := flush(false); err != nil {
				res.DurationMS = t.ms()
				return res, err
			}
		}
	}
	if err := flush(true); err != nil {
		res.DurationMS = t.ms()
		return res, err
	}
	res.DurationMS = t.ms()
	return res, nil
}

func preparePoCTable(ctx context.Context, conn driver.Conn, database, table string) error {
	const node = "sink.clickhouse"
	if err := rejectSQLIdent(database); err != nil {
		return opErr(node, "validate_database", err)
	}
	if err := rejectSQLIdent(table); err != nil {
		return opErr(node, "validate_table", err)
	}
	if err := conn.Exec(ctx, fmt.Sprintf("CREATE DATABASE IF NOT EXISTS %s", database)); err != nil {
		return opErr(node, "create_database", err)
	}
	fqn := database + "." + table
	drop := fmt.Sprintf("DROP TABLE IF EXISTS %s", fqn)
	if err := conn.Exec(ctx, drop); err != nil {
		return opErr(node, "drop_table", err)
	}
	ddl := fmt.Sprintf(`
CREATE TABLE %s (
    sku String,
    sales_qty Int64,
    sales_amount Decimal(18, 4),
    run_id String
) ENGINE = MergeTree
ORDER BY (run_id, sku)
`, fqn)
	if err := conn.Exec(ctx, ddl); err != nil {
		return opErr(node, "create_table", err)
	}
	return nil
}

func readClickHouseSales(ctx context.Context, conn driver.Conn, table, runID string) ([]SalesRow, error) {
	const node = "sink.clickhouse"
	rows, err := conn.Query(ctx, fmt.Sprintf(`
SELECT sku, sales_qty, sales_amount
FROM %s
WHERE run_id = ?
ORDER BY sku
`, table), runID)
	if err != nil {
		return nil, opErr(node, "query_roundtrip", err)
	}
	defer rows.Close()

	var out []SalesRow
	for rows.Next() {
		var sku string
		var qty int64
		var amount decimal.Decimal
		if err := rows.Scan(&sku, &qty, &amount); err != nil {
			return nil, opErr(node, "scan_roundtrip", err)
		}
		out = append(out, SalesRow{SKU: sku, Qty: qty, Amount: amount})
	}
	if err := rows.Err(); err != nil {
		return nil, opErr(node, "rows_roundtrip", err)
	}
	return out, nil
}

func rejectSQLIdent(s string) error {
	if s == "" {
		return fmt.Errorf("empty identifier")
	}
	for _, r := range s {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '_' {
			continue
		}
		return fmt.Errorf("identifier %q is not a safe SQL identifier", s)
	}
	return nil
}

// ExpandSales repeats the sample result so the writer crosses batch boundaries.
func ExpandSales(base []SalesRow, total int) []SalesRow {
	if total <= len(base) {
		out := make([]SalesRow, len(base))
		copy(out, base)
		return out
	}
	out := make([]SalesRow, 0, total)
	out = append(out, base...)
	for i := len(base); i < total; i++ {
		src := base[i%len(base)]
		out = append(out, SalesRow{
			SKU:    fmt.Sprintf("GEN%05d", i),
			Qty:    src.Qty,
			Amount: src.Amount,
		})
	}
	return out
}
