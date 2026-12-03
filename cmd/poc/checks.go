package main

import (
	"context"
	"database/sql/driver"
	"fmt"
	"math/big"
	"path/filepath"
	"strings"
	"time"

	duckdb "github.com/duckdb/duckdb-go/v2"
	"github.com/shopspring/decimal"
)

type CheckResult struct {
	Name       string  `json:"name"`
	Passed     bool    `json:"passed"`
	DurationMS int64   `json:"duration_ms"`
	Detail     string  `json:"detail,omitempty"`
	Error      string  `json:"error,omitempty"`
	RSSAfter   *uint64 `json:"rss_after_bytes"`
}

func okCheck(name string, started stopwatch, detail string) CheckResult {
	return CheckResult{Name: name, Passed: true, DurationMS: started.ms(), Detail: detail, RSSAfter: rssBytes()}
}

func failCheck(name string, started stopwatch, err error) CheckResult {
	msg := ""
	if err != nil {
		msg = err.Error()
	}
	return CheckResult{Name: name, Passed: false, DurationMS: started.ms(), Error: msg, RSSAfter: rssBytes()}
}

// VerifyDedicatedConnection confirms that TEMP TABLE is connection-scoped
// and invisible on a second connection of the same database/sql pool.
func VerifyDedicatedConnection(ctx context.Context, sess *Session) CheckResult {
	const name = "dedicated_connection_temp_table"
	t := startTimer()
	const node = "session"
	if err := sess.Exec(ctx, node, "create_temp", `CREATE TEMP TABLE poc_temp (sku VARCHAR, amount DECIMAL(18,4))`); err != nil {
		return failCheck(name, t, err)
	}
	if err := sess.Exec(ctx, node, "insert_temp", `INSERT INTO poc_temp VALUES ('000123', 1.2500)`); err != nil {
		return failCheck(name, t, err)
	}

	var amount string
	if err := sess.Conn.QueryRowContext(ctx, `SELECT amount::VARCHAR FROM poc_temp WHERE sku = '000123'`).Scan(&amount); err != nil {
		return failCheck(name, t, opErr(node, "select_temp_same_conn", err))
	}
	if amount != "1.2500" && amount != "1.25" {
		got, _ := decimal.NewFromString(amount)
		want := decimal.RequireFromString("1.2500")
		if !got.Equal(want) {
			return failCheck(name, t, opErr(node, "temp_value", fmt.Errorf("got %s, want 1.2500", amount)))
		}
	}

	other, err := sess.DB.Conn(ctx)
	if err != nil {
		return failCheck(name, t, opErr(node, "second_conn", err))
	}
	defer other.Close()

	var ignored string
	err = other.QueryRowContext(ctx, `SELECT amount::VARCHAR FROM poc_temp`).Scan(&ignored)
	if err == nil {
		return failCheck(name, t, opErr(node, "temp_isolation", fmt.Errorf("temporary table was visible on a second connection")))
	}
	if !looksLikeMissingTable(err) {
		return failCheck(name, t, opErr(node, "temp_isolation_unexpected", fmt.Errorf("expected missing-table error, got: %w", err)))
	}
	return okCheck(name, t, "TEMP TABLE visible on dedicated conn, invisible on a second pool connection")
}

func looksLikeMissingTable(err error) bool {
	if err == nil {
		return false
	}
	s := strings.ToLower(err.Error())
	return strings.Contains(s, "does not exist") || strings.Contains(s, "not found") || strings.Contains(s, "catalog error")
}

// VerifyAppenderDecimal writes DECIMAL values through the official Appender
// on the dedicated connection and reads them back exactly.
func VerifyAppenderDecimal(ctx context.Context, sess *Session) CheckResult {
	const name = "appender_decimal"
	const node = "session"
	t := startTimer()
	if err := sess.Exec(ctx, node, "create_appender_table", `
CREATE OR REPLACE TABLE poc_appender (
    sku VARCHAR,
    amount DECIMAL(18, 4)
)`); err != nil {
		return failCheck(name, t, err)
	}

	want := []SalesRow{
		{SKU: "A", Amount: decimal.RequireFromString("0.1000")},
		{SKU: "B", Amount: decimal.RequireFromString("0.2000")},
		{SKU: "C", Amount: decimal.RequireFromString("0.3000")},
	}
	err := sess.Conn.Raw(func(dc any) error {
		drv, ok := dc.(driver.Conn)
		if !ok {
			return fmt.Errorf("driver connection has type %T, not driver.Conn", dc)
		}
		app, err := duckdb.NewAppenderFromConn(drv, "", "poc_appender")
		if err != nil {
			return opErr(node, "new_appender", err)
		}
		defer app.Close()
		for _, row := range want {
			dv, err := toDuckDBDecimal(row.Amount, 18, 4)
			if err != nil {
				return opErr(node, "to_duckdb_decimal", err)
			}
			if err := app.AppendRow(row.SKU, dv); err != nil {
				return opErr(node, "append_row", err)
			}
		}
		if err := app.Flush(); err != nil {
			return opErr(node, "appender_flush", err)
		}
		return nil
	})
	if err != nil {
		return failCheck(name, t, err)
	}

	got, err := querySalesFrom(ctx, sess, node, `
SELECT sku, 0::BIGINT AS sales_qty, amount AS sales_amount FROM poc_appender
`)
	if err != nil {
		return failCheck(name, t, err)
	}
	if len(got) != len(want) {
		return failCheck(name, t, fmt.Errorf("got %d rows, want %d", len(got), len(want)))
	}
	for i := range want {
		if got[i].SKU != want[i].SKU || !got[i].Amount.Equal(want[i].Amount) {
			return failCheck(name, t, fmt.Errorf("row %d: got %s %s, want %s %s", i, got[i].SKU, got[i].Amount, want[i].SKU, want[i].Amount))
		}
	}
	sum := decimal.Zero
	for _, r := range got {
		sum = sum.Add(r.Amount)
	}
	if !sum.Equal(decimal.RequireFromString("0.6000")) {
		return failCheck(name, t, fmt.Errorf("0.1+0.2+0.3 got %s, want 0.6000 (float residual would indicate precision loss)", sum))
	}
	return okCheck(name, t, "Appender wrote DECIMAL(18,4); 0.1+0.2+0.3 == 0.6 exactly")
}

// VerifyDecimalDivision records DuckDB's exact DECIMAL division result and
// confirms a Parquet round-trip keeps that value (not a float approximation).
func VerifyDecimalDivision(ctx context.Context, sess *Session, outDir string) CheckResult {
	const name = "decimal_division_parquet"
	const node = "transform.aggregate"
	t := startTimer()
	if err := sess.Exec(ctx, node, "create_div", `
CREATE OR REPLACE TABLE poc_div AS
SELECT (1::DECIMAL(18, 8) / 3)::DECIMAL(18, 8) AS amount
`); err != nil {
		return failCheck(name, t, err)
	}
	var duckValue string
	if err := sess.Conn.QueryRowContext(ctx, `SELECT amount::VARCHAR FROM poc_div`).Scan(&duckValue); err != nil {
		return failCheck(name, t, opErr(node, "select_div", err))
	}
	path := filepath.Join(outDir, "div.parquet")
	if err := writeParquet(ctx, sess, node, `SELECT amount FROM poc_div`, path); err != nil {
		return failCheck(name, t, err)
	}
	rel, err := parquetRelation(path)
	if err != nil {
		return failCheck(name, t, err)
	}
	var parquetValue string
	q := fmt.Sprintf("SELECT amount::VARCHAR FROM (%s)", rel)
	if err := sess.Conn.QueryRowContext(ctx, q).Scan(&parquetValue); err != nil {
		return failCheck(name, t, opErr(node, "select_parquet_div", err))
	}
	d1, err1 := decimal.NewFromString(duckValue)
	d2, err2 := decimal.NewFromString(parquetValue)
	if err1 != nil || err2 != nil {
		return failCheck(name, t, fmt.Errorf("parse decimals duck=%q parquet=%q err1=%v err2=%v", duckValue, parquetValue, err1, err2))
	}
	if !d1.Equal(d2) {
		return failCheck(name, t, fmt.Errorf("parquet %s != duckdb %s", parquetValue, duckValue))
	}
	// A binary64 1/3 is 0.3333333333333333; DECIMAL(18,8) must be shorter and exact at scale 8.
	if d1.Exponent() < -8 {
		return failCheck(name, t, fmt.Errorf("value %s has scale beyond DECIMAL(18,8)", duckValue))
	}
	return okCheck(name, t, fmt.Sprintf("1/3 as DECIMAL(18,8) = %s, identical after Parquet round-trip", duckValue))
}

// VerifyCancelAndRelease starts a long query, cancels it, closes Rows, and
// confirms the dedicated connection can still run a short query afterwards.
func VerifyCancelAndRelease(ctx context.Context, sess *Session) CheckResult {
	const name = "cancel_and_release"
	const node = "session"
	t := startTimer()
	rssBefore := rssBytes()

	qctx, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
	defer cancel()
	rows, err := sess.Conn.QueryContext(qctx, `SELECT sum(i) FROM range(100000000000) AS t(i)`)
	canceled := false
	if err != nil {
		if qctx.Err() != nil || isCancelErr(err) {
			canceled = true
		} else {
			return failCheck(name, t, opErr(node, "long_query_start", err))
		}
	} else {
		defer rows.Close()
		if rows.Next() {
			var v any
			_ = rows.Scan(&v)
		}
		err = rows.Err()
		closeErr := rows.Close()
		if qctx.Err() != nil || isCancelErr(err) || isCancelErr(closeErr) {
			canceled = true
		} else if err != nil {
			return failCheck(name, t, opErr(node, "long_query", err))
		} else {
			return failCheck(name, t, fmt.Errorf("long query finished before cancellation; cannot validate cancel path"))
		}
	}

	// The canceled connection should still accept a new short statement, or we
	// replace it with a fresh dedicated connection if the driver marked it bad.
	shortCtx, shortCancel := context.WithTimeout(ctx, 5*time.Second)
	defer shortCancel()
	var one int
	err = sess.Conn.QueryRowContext(shortCtx, `SELECT 1`).Scan(&one)
	if err != nil {
		_ = sess.Conn.Close()
		fresh, ferr := sess.DB.Conn(ctx)
		if ferr != nil {
			return failCheck(name, t, opErr(node, "reopen_conn_after_cancel", fmt.Errorf("short query: %v; reopen: %w", err, ferr)))
		}
		sess.Conn = fresh
		if err := sess.Conn.QueryRowContext(shortCtx, `SELECT 1`).Scan(&one); err != nil {
			return failCheck(name, t, opErr(node, "query_after_cancel", err))
		}
	}
	if one != 1 {
		return failCheck(name, t, fmt.Errorf("SELECT 1 after cancel returned %d", one))
	}
	if !canceled {
		return failCheck(name, t, fmt.Errorf("cancel was not observed"))
	}
	detail := "canceled long range() query; subsequent SELECT 1 succeeded"
	if rssBefore != nil {
		detail += fmt.Sprintf("; rss_before_bytes=%d", *rssBefore)
	}
	return okCheck(name, t, detail)
}

func isCancelErr(err error) bool {
	if err == nil {
		return false
	}
	if err == context.Canceled || err == context.DeadlineExceeded {
		return true
	}
	s := strings.ToLower(err.Error())
	return strings.Contains(s, "context canceled") ||
		strings.Contains(s, "deadline exceeded") ||
		strings.Contains(s, "interrupt") ||
		strings.Contains(s, "canceled") ||
		strings.Contains(s, "cancelled")
}

type TwoNodeResult struct {
	Check            CheckResult `json:"check"`
	Node1Parquet     string      `json:"node1_parquet"`
	Node1Rows        int         `json:"node1_rows"`
	Node2Error       string      `json:"node2_error"`
	ReopenAfterClose bool        `json:"reopen_after_close"`
	ReopenRows       int         `json:"reopen_rows"`
}

// VerifyTwoNodeMaterialization writes a real node-1 Parquet artifact, injects a
// real I/O failure in node 2, closes the session, and re-reads the node-1 file
// from a brand new DuckDB instance.
func VerifyTwoNodeMaterialization(ctx context.Context, csvPath, workDir string) TwoNodeResult {
	const name = "two_node_materialize_and_fault"
	t := startTimer()
	res := TwoNodeResult{}

	sess, err := OpenSession(ctx, SessionConfig{WorkDir: filepath.Join(workDir, "run-session")})
	if err != nil {
		res.Check = failCheck(name, t, err)
		return res
	}

	if err := loadOrdersCSV(ctx, sess, csvPath); err != nil {
		_ = sess.Close()
		res.Check = failCheck(name, t, err)
		return res
	}
	node1 := filepath.Join(workDir, "artifacts", "nodes", "aggregate", "out.parquet")
	res.Node1Parquet = node1
	if err := writeParquet(ctx, sess, "aggregate", aggregateSQL, node1); err != nil {
		_ = sess.Close()
		res.Check = failCheck(name, t, err)
		return res
	}
	rel, err := parquetRelation(node1)
	if err != nil {
		_ = sess.Close()
		res.Check = failCheck(name, t, err)
		return res
	}
	got, err := querySalesFrom(ctx, sess, "aggregate", rel)
	if err != nil {
		_ = sess.Close()
		res.Check = failCheck(name, t, err)
		return res
	}
	if err := compareSales(got, ExpectedSalesFromSample()); err != nil {
		_ = sess.Close()
		res.Check = failCheck(name, t, opErr("aggregate", "compare_expected", err))
		return res
	}
	res.Node1Rows = len(got)

	// Node 2: real I/O failure — destination parent directory does not exist
	// and is not created, so COPY must fail. The node-1 artifact stays as-is.
	missingDir := filepath.Join(workDir, "artifacts", "nodes", "sink_parquet", "missing")
	badPath := filepath.Join(missingDir, "out.parquet")
	if err := rejectSQLLiteral(badPath); err != nil {
		_ = sess.Close()
		res.Check = failCheck(name, t, err)
		return res
	}
	failSQL := fmt.Sprintf(`COPY (%s) TO '%s' (FORMAT PARQUET, COMPRESSION ZSTD)`, aggregateSQL, sqlQuote(badPath))
	err = sess.Exec(ctx, "sink.parquet", "copy_missing_dir", failSQL)
	if err == nil {
		_ = sess.Close()
		res.Check = failCheck(name, t, fmt.Errorf("node 2 was expected to fail when writing %s", badPath))
		return res
	}
	res.Node2Error = err.Error()
	if !strings.Contains(res.Node2Error, "node=sink.parquet") {
		_ = sess.Close()
		res.Check = failCheck(name, t, fmt.Errorf("error is missing node context: %s", res.Node2Error))
		return res
	}

	if err := sess.Close(); err != nil {
		res.Check = failCheck(name, t, err)
		return res
	}

	reopenDir := filepath.Join(workDir, "reopen-session")
	reopened, err := ReadParquetIndependent(ctx, reopenDir, node1)
	if err != nil {
		res.Check = failCheck(name, t, err)
		return res
	}
	if err := compareSales(reopened, ExpectedSalesFromSample()); err != nil {
		res.Check = failCheck(name, t, opErr("reopen.parquet", "compare_expected", err))
		return res
	}
	res.ReopenAfterClose = true
	res.ReopenRows = len(reopened)
	res.Check = okCheck(name, t, fmt.Sprintf("node 1 parquet survived session close; node 2 error: %s", res.Node2Error))
	return res
}

func toDuckDBDecimal(d decimal.Decimal, width, scale uint8) (duckdb.Decimal, error) {
	units := d.Shift(int32(scale))
	if !units.Equal(units.Truncate(0)) {
		return duckdb.Decimal{}, fmt.Errorf("%s does not fit DECIMAL(%d,%d)", d, width, scale)
	}
	i := new(big.Int)
	s := units.StringFixed(0)
	if _, ok := i.SetString(s, 10); !ok {
		return duckdb.Decimal{}, fmt.Errorf("cannot parse unscaled decimal %q", s)
	}
	return duckdb.Decimal{Width: width, Scale: scale, Value: i}, nil
}
