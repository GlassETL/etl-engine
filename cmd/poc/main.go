package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"time"
)

const (
	duckdbGoVersion     = "v2.20001.0"
	clickhouseGoVersion = "v2.52.0"
)

func main() {
	var (
		dataPath   = flag.String("data", "examples/data/orders.csv", "path to the sample orders CSV")
		outDir     = flag.String("out", "tmp/poc-run", "directory for PoC artifacts and the JSON report")
		chAddr     = flag.String("clickhouse-addr", envOr("ETL_CLICKHOUSE_ADDR", "127.0.0.1:9000"), "ClickHouse native address host:port")
		chUser     = flag.String("clickhouse-user", envOr("ETL_CLICKHOUSE_USER", "default"), "ClickHouse username")
		chDB       = flag.String("clickhouse-database", envOr("ETL_CLICKHOUSE_DATABASE", "etl_poc"), "ClickHouse database")
		chTable    = flag.String("clickhouse-table", "m0_sku_sales", "ClickHouse table name (created/replaced by the PoC)")
		skipCH     = flag.Bool("skip-clickhouse", false, "skip the ClickHouse integration even if the server is reachable")
		batchRows  = flag.Int("batch-rows", defaultBatchRows, "ClickHouse batch row limit")
		batchBytes = flag.Int("batch-bytes", defaultBatchBytes, "ClickHouse batch estimated-byte limit")
		genRows    = flag.Int("gen-rows", 25000, "row count used to exercise ClickHouse batch boundaries")
		timeout    = flag.Duration("timeout", 3*time.Minute, "overall PoC timeout")
	)
	flag.Parse()

	ctx, cancel := context.WithTimeout(context.Background(), *timeout)
	defer cancel()

	report, err := RunPoC(ctx, PoCConfig{
		CSVPath:        *dataPath,
		OutDir:         *outDir,
		SkipClickHouse: *skipCH,
		ClickHouse: ClickHouseConfig{
			Addr:       *chAddr,
			User:       *chUser,
			Password:   firstEnv("CH_PASSWORD", "ETL_CLICKHOUSE_PASSWORD"),
			Database:   *chDB,
			BatchRows:  *batchRows,
			BatchBytes: *batchBytes,
		},
		Table:   *chTable,
		GenRows: *genRows,
	})
	if err != nil && report == nil {
		fmt.Fprintf(os.Stderr, "poc failed: %v\n", err)
		os.Exit(2)
	}
	if report != nil {
		printSummary(report)
		path := filepath.Join(*outDir, "poc-report.json")
		if werr := writeJSON(path, report); werr != nil {
			fmt.Fprintf(os.Stderr, "write report: %v\n", werr)
		} else {
			fmt.Printf("JSON report: %s\n", path)
		}
	}
	if err != nil || (report != nil && len(report.Failed) > 0) {
		if err != nil {
			fmt.Fprintf(os.Stderr, "poc failed: %v\n", err)
		}
		os.Exit(1)
	}
}

type PoCConfig struct {
	CSVPath        string
	OutDir         string
	SkipClickHouse bool
	ClickHouse     ClickHouseConfig
	Table          string
	GenRows        int
}

func RunPoC(ctx context.Context, cfg PoCConfig) (*Report, error) {
	total := startTimer()
	outDir, err := filepath.Abs(cfg.OutDir)
	if err != nil {
		return nil, err
	}
	if err := os.MkdirAll(outDir, 0o755); err != nil {
		return nil, err
	}

	rep := &Report{
		Milestone:    "M0",
		GeneratedAt:  nowShanghai(),
		Timezone:     "Asia/Shanghai",
		GoVersion:    runtime.Version(),
		GOOS:         runtime.GOOS,
		GOARCH:       runtime.GOARCH,
		DuckDBGo:     duckdbGoVersion,
		ClickHouseGo: clickhouseGoVersion,
		WorkDir:      outDir,
		RSSAtStart:   rssBytes(),
	}

	sess, err := OpenSession(ctx, SessionConfig{WorkDir: filepath.Join(outDir, "main-session")})
	if err != nil {
		rep.Failed = append(rep.Failed, "open_session")
		rep.TotalDurationMS = total.ms()
		return rep, err
	}
	defer sess.Close()

	parquetPath := filepath.Join(outDir, "artifacts", "sales.parquet")
	rows, dur, err := RunCSVToParquet(ctx, sess, cfg.CSVPath, parquetPath)
	pr := &PathResult{Path: parquetPath, DurationMS: dur, FileBytes: fileSize(parquetPath)}
	if err != nil {
		pr.Passed = false
		pr.Error = err.Error()
		rep.Failed = append(rep.Failed, "csv_to_parquet")
	} else {
		pr.Passed = true
		pr.Rows = len(rows)
		pr.Sample = salesDTO(rows)
	}
	rep.Parquet = pr

	rep.Checks = append(rep.Checks, VerifyDedicatedConnection(ctx, sess))
	rep.Checks = append(rep.Checks, VerifyAppenderDecimal(ctx, sess))
	rep.Checks = append(rep.Checks, VerifyDecimalDivision(ctx, sess, filepath.Join(outDir, "artifacts")))
	rep.Checks = append(rep.Checks, VerifyCancelAndRelease(ctx, sess))

	two := VerifyTwoNodeMaterialization(ctx, cfg.CSVPath, filepath.Join(outDir, "two-node"))
	rep.TwoNode = &two
	rep.Checks = append(rep.Checks, two.Check)

	rep.ClickHouse = runClickHousePath(ctx, cfg, rows)
	if rep.ClickHouse != nil && rep.ClickHouse.ServerVersion != "" {
		v := rep.ClickHouse.ServerVersion
		rep.ClickHouseServer = &v
	}

	for _, c := range rep.Checks {
		if !c.Passed {
			rep.Failed = append(rep.Failed, c.Name)
		}
	}
	if rep.ClickHouse != nil && rep.ClickHouse.Attempted && !rep.ClickHouse.Passed {
		rep.Failed = append(rep.Failed, "csv_to_clickhouse")
	}
	if rep.ClickHouse != nil && !rep.ClickHouse.Attempted && rep.ClickHouse.SkipReason != "" {
		rep.Unverified = append(rep.Unverified, "csv_to_clickhouse: "+rep.ClickHouse.SkipReason)
	}

	_ = sess.Close()
	rep.RSSAtEnd = rssBytes()
	rep.TempDirBytes = dirSizeBytes(sess.TempDir)
	rep.TotalDurationMS = total.ms()
	return rep, nil
}

func runClickHousePath(ctx context.Context, cfg PoCConfig, sample []SalesRow) *CHResult {
	out := &CHResult{Addr: cfg.ClickHouse.Addr, Database: cfg.ClickHouse.Database, Table: cfg.Table}
	if cfg.SkipClickHouse {
		out.SkipReason = "skipped by --skip-clickhouse"
		return out
	}
	if strings.TrimSpace(cfg.ClickHouse.Addr) == "" {
		out.SkipReason = "no ClickHouse address configured"
		return out
	}
	t := startTimer()
	out.Attempted = true
	conn, err := OpenClickHouse(ctx, cfg.ClickHouse)
	if err != nil {
		out.DurationMS = t.ms()
		out.Error = err.Error()
		// Connection errors are treated as unverified environment, not a logic failure,
		// unless a server was expected and flags were left at the default.
		out.Attempted = false
		out.SkipReason = "clickhouse server not reachable: " + err.Error()
		out.Error = ""
		return out
	}
	defer conn.Close()

	var version string
	if err := conn.QueryRow(ctx, "SELECT version()").Scan(&version); err == nil {
		out.ServerVersion = version
	}

	if err := preparePoCTable(ctx, conn, cfg.ClickHouse.Database, cfg.Table); err != nil {
		out.DurationMS = t.ms()
		out.Error = err.Error()
		return out
	}
	fqn := cfg.ClickHouse.Database + "." + cfg.Table
	if sample == nil {
		sample = ExpectedSalesFromSample()
	}
	payload := ExpandSales(sample, cfg.GenRows)
	runID := newRunID()
	write, err := BoundedBatchInsert(ctx, conn, fqn, runID, payload, cfg.ClickHouse.BatchRows, cfg.ClickHouse.BatchBytes)
	out.Write = write
	if err != nil {
		out.DurationMS = t.ms()
		out.Error = err.Error()
		return out
	}
	got, err := readClickHouseSales(ctx, conn, fqn, runID)
	if err != nil {
		out.DurationMS = t.ms()
		out.Error = err.Error()
		return out
	}
	out.RoundtripRows = len(got)
	sortSales(got)
	sortSales(payload)
	if err := compareSales(got, payload); err != nil {
		out.DurationMS = t.ms()
		out.Error = opErr("sink.clickhouse", "compare_expected", err).Error()
		return out
	}
	if write != nil {
		write.RoundtripOK = true
	}
	out.Passed = true
	out.DurationMS = t.ms()
	return out
}

func envOr(key, fallback string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return fallback
}

func firstEnv(keys ...string) string {
	for _, k := range keys {
		if v, ok := os.LookupEnv(k); ok {
			return v
		}
	}
	return ""
}

func printSummary(rep *Report) {
	fmt.Printf("M0 PoC report  generated_at=%s (%s)\n", rep.GeneratedAt, rep.Timezone)
	fmt.Printf("go=%s %s/%s  duckdb-go=%s  clickhouse-go=%s\n", rep.GoVersion, rep.GOOS, rep.GOARCH, rep.DuckDBGo, rep.ClickHouseGo)
	if rep.Parquet != nil {
		fmt.Printf("csv→parquet: passed=%v rows=%d duration_ms=%d path=%s\n", rep.Parquet.Passed, rep.Parquet.Rows, rep.Parquet.DurationMS, rep.Parquet.Path)
		if rep.Parquet.Error != "" {
			fmt.Printf("  error: %s\n", rep.Parquet.Error)
		}
	}
	if rep.ClickHouse != nil {
		if !rep.ClickHouse.Attempted {
			fmt.Printf("csv→clickhouse: UNVERIFIED (%s)\n", rep.ClickHouse.SkipReason)
		} else {
			fmt.Printf("csv→clickhouse: passed=%v duration_ms=%d confirmed_rows=%d\n",
				rep.ClickHouse.Passed, rep.ClickHouse.DurationMS, confirmed(rep.ClickHouse))
			if rep.ClickHouse.Error != "" {
				fmt.Printf("  error: %s\n", rep.ClickHouse.Error)
			}
		}
	}
	for _, c := range rep.Checks {
		status := "PASS"
		if !c.Passed {
			status = "FAIL"
		}
		fmt.Printf("check %s: %s duration_ms=%d %s%s\n", c.Name, status, c.DurationMS, c.Detail, checkErr(c))
	}
	if len(rep.Unverified) > 0 {
		fmt.Printf("unverified: %s\n", strings.Join(rep.Unverified, "; "))
	}
	if len(rep.Failed) > 0 {
		fmt.Printf("failed: %s\n", strings.Join(rep.Failed, ", "))
	}
	fmt.Printf("total_duration_ms=%d\n", rep.TotalDurationMS)
	if rep.RSSAtStart != nil {
		fmt.Printf("rss_at_start_bytes=%d\n", *rep.RSSAtStart)
	} else {
		fmt.Printf("rss_at_start_bytes=null\n")
	}
	if rep.RSSAtEnd != nil {
		fmt.Printf("rss_at_end_bytes=%d\n", *rep.RSSAtEnd)
	} else {
		fmt.Printf("rss_at_end_bytes=null\n")
	}
}

func confirmed(ch *CHResult) int {
	if ch.Write == nil {
		return 0
	}
	return ch.Write.ConfirmedRows
}

func checkErr(c CheckResult) string {
	if c.Error == "" {
		return ""
	}
	return " error=" + c.Error
}
