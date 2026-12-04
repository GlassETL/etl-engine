package nodes

import (
	"context"
	"database/sql"
	"fmt"
	"math/big"
	"strings"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	duckdb "github.com/duckdb/duckdb-go/v2"
	"github.com/shopspring/decimal"

	"github.com/GlassETL/etl-engine/internal/connection"
	"github.com/GlassETL/etl-engine/internal/dataset"
	"github.com/GlassETL/etl-engine/internal/node"
)

const (
	defaultCHBatchRows  = 10_000
	defaultCHBatchBytes = 16 << 20
)

type chSink struct{ spec node.NodeSpec }

func newClickHouseSink(spec node.NodeSpec, _ *node.Definition) (node.Operator, error) {
	return &chSink{spec: spec}, nil
}

func (o *chSink) Category() string { return node.CategorySink }

type chSinkConfig struct {
	Connection string `json:"connection"`
	Database   string `json:"database"`
	Table      string `json:"table"`
	Columns    []struct {
		Source string `json:"source"`
		Target string `json:"target"`
	} `json:"columns"`
	IncludeRunIDColumn string `json:"include_run_id_column"`
	WriteMode          string `json:"write_mode"`
	BatchRows          int    `json:"batch_rows"`
	BatchBytes         int    `json:"batch_bytes"`
}

// ClickHouseBatch is one bounded write attempt.
type ClickHouseBatch struct {
	ID               int    `json:"id"`
	Rows             int    `json:"rows"`
	EstimatedBytes   int    `json:"estimated_bytes"`
	Status           string `json:"status"` // confirmed, failed, uncertain
	Error            string `json:"error,omitempty"`
	RetryRecommended bool   `json:"retry_recommended"`
}

// ClickHouseWriteReport is the sink write report recorded on the node metrics.
type ClickHouseWriteReport struct {
	RunID           string            `json:"run_id"`
	SinkID          string            `json:"sink_id"`
	Connection      string            `json:"connection"`
	Table           string            `json:"table"`
	ConfirmedRows   int               `json:"confirmed_rows"`
	Batches         []ClickHouseBatch `json:"batches"`
	UncertainExists bool              `json:"uncertain_exists"`
	DurationMS      int64             `json:"duration_ms"`
}

func (o *chSink) Write(ctx context.Context, env *node.Env, inputs dataset.Inputs) (*node.WriteResult, error) {
	var cfg chSinkConfig
	if err := decodeConfig(o.spec.Config, &cfg); err != nil {
		return nil, err
	}
	if cfg.Connection == "" || cfg.Table == "" || len(cfg.Columns) == 0 {
		return nil, fmt.Errorf("ClickHouse 输出需要连接、目标表和字段映射")
	}
	if cfg.BatchRows <= 0 {
		cfg.BatchRows = defaultCHBatchRows
	}
	if cfg.BatchBytes <= 0 {
		cfg.BatchBytes = defaultCHBatchBytes
	}
	in, ok := inputs.First("in")
	if !ok {
		return nil, fmt.Errorf("缺少输入")
	}
	if env.Connections == nil {
		return nil, fmt.Errorf("未提供连接配置。请使用 --connections 指定连接文件")
	}
	connCfg, err := connection.Lookup(env.Connections, cfg.Connection, "clickhouse")
	if err != nil {
		return nil, err
	}
	database := cfg.Database
	if database == "" {
		database = connCfg.Config.Database
	}
	if err := rejectIdent(database); err != nil {
		return nil, fmt.Errorf("数据库名非法：%w", err)
	}
	if err := rejectIdent(cfg.Table); err != nil {
		return nil, fmt.Errorf("表名非法：%w", err)
	}
	start := time.Now()
	ch, err := openClickHouse(ctx, connCfg)
	if err != nil {
		return nil, err
	}
	defer ch.Close()

	fqn := database + "." + cfg.Table
	colTypes, err := describeClickHouseTable(ctx, ch, database, cfg.Table)
	if err != nil {
		return nil, err
	}
	targets := make([]string, 0, len(cfg.Columns)+1)
	sources := make([]string, 0, len(cfg.Columns)+1)
	for _, m := range cfg.Columns {
		if _, ok := colTypes[m.Target]; !ok {
			return nil, fmt.Errorf("目标表 %s 没有列 %s。目标表必须预先创建", fqn, m.Target)
		}
		if _, ok := in.Schema.Lookup(m.Source); !ok && len(in.Schema.Fields) > 0 {
			return nil, fmt.Errorf("输入中没有字段 %s，无法映射到 %s", m.Source, m.Target)
		}
		targets = append(targets, m.Target)
		sources = append(sources, m.Source)
	}
	runCol := cfg.IncludeRunIDColumn
	if runCol != "" {
		if _, ok := colTypes[runCol]; !ok {
			return nil, fmt.Errorf("目标表没有运行编号列 %s", runCol)
		}
		targets = append(targets, runCol)
	}

	writeMode := strings.ToLower(strings.TrimSpace(cfg.WriteMode))
	if writeMode == "" {
		writeMode = "append"
	}
	if writeMode != "append" && writeMode != "idempotent" {
		return nil, fmt.Errorf("write_mode 仅支持 append 或 idempotent")
	}
	if writeMode == "idempotent" {
		if runCol == "" {
			return nil, fmt.Errorf("ClickHouse 幂等写入需要配置 include_run_id_column。只保证本表本运行不重复写入，不是跨 Sink 的全局事务")
		}
		escaped := strings.ReplaceAll(env.RunID, "'", "\\'")
		q := "SELECT count() FROM " + fqn + " WHERE " + quoteCHIdents([]string{runCol}) + " = '" + escaped + "'"
		row := ch.QueryRow(ctx, q)
		var existing uint64
		if err := row.Scan(&existing); err != nil {
			return nil, fmt.Errorf("检查本运行是否已写入失败：%w", err)
		}
		want, err := env.Session.Count(ctx, o.spec.ID, in.Reference.Name)
		if err != nil {
			return nil, err
		}
		if existing > 0 {
			if want != nil && int64(existing) == *want {
				n := int64(existing)
				repSkip := &ClickHouseWriteReport{RunID: env.RunID, SinkID: o.spec.ID, Connection: cfg.Connection, Table: fqn, ConfirmedRows: int(existing)}
				metrics := reportMetrics(repSkip)
				metrics["idempotent"] = "skipped_already_committed"
				return &node.WriteResult{RowCount: &n, URI: "clickhouse://" + connCfg.Redacted() + "/" + fqn, Metrics: metrics}, nil
			}
			return nil, fmt.Errorf("目标表已有本运行的 %d 行，与本次输入不一致，拒绝自动清理或重写。这不是 exactly-once 跨系统事务，请人工确认后再运行", existing)
		}
	}

	selectSQL, err := buildSelect(in.Reference.Name, sources)

	if err != nil {
		return nil, err
	}
	rows, err := env.Session.Query(ctx, o.spec.ID, "clickhouse_read", selectSQL)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	insertSQL := "INSERT INTO " + fqn + " (" + quoteCHIdents(targets) + ")"
	rep := &ClickHouseWriteReport{
		RunID:      env.RunID,
		SinkID:     o.spec.ID,
		Connection: cfg.Connection,
		Table:      fqn,
	}
	if err := writeBounded(ctx, ch, rows, sources, targets, colTypes, runCol, env.RunID, cfg.BatchRows, cfg.BatchBytes, insertSQL, rep); err != nil {
		rep.DurationMS = time.Since(start).Milliseconds()
		n := int64(rep.ConfirmedRows)
		return &node.WriteResult{RowCount: &n, Metrics: reportMetrics(rep)}, fmt.Errorf("ClickHouse 写入未完全确认：%w", err)
	}
	rep.DurationMS = time.Since(start).Milliseconds()
	n := int64(rep.ConfirmedRows)
	return &node.WriteResult{RowCount: &n, URI: "clickhouse://" + connCfg.Redacted() + "/" + fqn, Metrics: reportMetrics(rep)}, nil
}

func reportMetrics(rep *ClickHouseWriteReport) map[string]any {
	return map[string]any{
		"clickhouse_write":  rep,
		"confirmed_rows":    rep.ConfirmedRows,
		"uncertain_exists":  rep.UncertainExists,
		"retry_recommended": false,
	}
}

func openClickHouse(ctx context.Context, cfg connection.Resolved) (driver.Conn, error) {
	conn, err := clickhouse.Open(&clickhouse.Options{
		Addr: []string{cfg.Addr()},
		Auth: clickhouse.Auth{
			Database: "default",
			Username: cfg.Config.Username,
			Password: cfg.Password,
		},
		DialTimeout:     5 * time.Second,
		MaxOpenConns:    2,
		MaxIdleConns:    1,
		ConnMaxLifetime: 10 * time.Minute,
		ClientInfo: clickhouse.ClientInfo{Products: []struct {
			Name    string
			Version string
		}{{Name: "glassetl-etl-engine", Version: "0.2.0-m4"}}},
	})
	if err != nil {
		return nil, fmt.Errorf("无法连接 ClickHouse（%s）：%w", cfg.Redacted(), err)
	}
	if err := conn.Ping(ctx); err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("ClickHouse 连接测试失败（%s）：%w", cfg.Redacted(), err)
	}
	return conn, nil
}

func describeClickHouseTable(ctx context.Context, conn driver.Conn, database, table string) (map[string]string, error) {
	rows, err := conn.Query(ctx, `
		SELECT name, type
		FROM system.columns
		WHERE database = ? AND table = ?
	`, database, table)
	if err != nil {
		return nil, fmt.Errorf("无法读取目标表结构：%w", err)
	}
	defer rows.Close()
	out := map[string]string{}
	for rows.Next() {
		var name, typ string
		if err := rows.Scan(&name, &typ); err != nil {
			return nil, err
		}
		out[name] = typ
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("目标表 %s.%s 不存在或没有列。请预先创建表后再写入", database, table)
	}
	return out, nil
}

func buildSelect(table string, cols []string) (string, error) {
	ident, err := quoteIdent(table)
	if err != nil {
		return "", err
	}
	var parts []string
	for _, c := range cols {
		ci, err := quoteIdent(c)
		if err != nil {
			return "", err
		}
		parts = append(parts, ci)
	}
	if len(parts) == 0 {
		return "SELECT 1 FROM " + ident + " WHERE 1=0", nil
	}
	return "SELECT " + strings.Join(parts, ", ") + " FROM " + ident, nil
}

func writeBounded(ctx context.Context, conn driver.Conn, rows *sql.Rows, sources, targets []string, colTypes map[string]string, runCol, runID string, batchRows, batchBytes int, insertSQL string, rep *ClickHouseWriteReport) error {
	var batch driver.Batch
	closeBatch := func() {
		if batch != nil {
			_ = batch.Close()
			batch = nil
		}
	}
	defer closeBatch()
	openBatch := func() error {
		if batch != nil {
			return nil
		}
		b, err := conn.PrepareBatch(ctx, insertSQL)
		if err != nil {
			return fmt.Errorf("PrepareBatch 失败：%w", err)
		}
		batch = b
		return nil
	}

	inBatch := 0
	est := 0
	batchID := 1
	flush := func() error {
		if inBatch == 0 || batch == nil {
			return nil
		}
		br := ClickHouseBatch{ID: batchID, Rows: inBatch, EstimatedBytes: est, Status: "confirmed"}
		sendErr := batch.Send()
		// Send 已结束本批次；Close 在已发送后是空操作。下一批评需重新 PrepareBatch。
		batch = nil
		if sendErr != nil {
			br.Status = classifyBatchError(sendErr)
			br.Error = sendErr.Error()
			br.RetryRecommended = false
			if br.Status == "uncertain" {
				rep.UncertainExists = true
			}
			rep.Batches = append(rep.Batches, br)
			return fmt.Errorf("批次 %d 状态为 %s，已禁止自动重试：%w", batchID, br.Status, sendErr)
		}
		rep.ConfirmedRows += inBatch
		rep.Batches = append(rep.Batches, br)
		batchID++
		inBatch = 0
		est = 0
		return nil
	}

	cols, err := rows.Columns()
	if err != nil {
		return err
	}
	for rows.Next() {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := openBatch(); err != nil {
			return err
		}
		raw := make([]any, len(cols))
		ptrs := make([]any, len(cols))
		for i := range raw {
			ptrs[i] = &raw[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			return fmt.Errorf("读取输入行失败：%w", err)
		}
		args := make([]any, 0, len(targets))
		rowBytes := 0
		for i, target := range targets {
			if runCol != "" && target == runCol && i >= len(sources) {
				args = append(args, runID)
				rowBytes += len(runID) + 8
				continue
			}
			val, n, err := convertForClickHouse(raw[i], colTypes[target], sources[i], target)
			if err != nil {
				return err
			}
			args = append(args, val)
			rowBytes += n
		}
		if err := batch.Append(args...); err != nil {
			br := ClickHouseBatch{ID: batchID, Rows: inBatch, Status: "failed", Error: err.Error(), RetryRecommended: false}
			rep.Batches = append(rep.Batches, br)
			return fmt.Errorf("批次追加失败（尚未发送，未自动重试）：%w", err)
		}
		inBatch++
		est += rowBytes
		if inBatch >= batchRows || est >= batchBytes {
			if err := flush(); err != nil {
				return err
			}
		}
	}
	if err := rows.Err(); err != nil {
		return err
	}
	return flush()
}

func classifyBatchError(err error) string {
	if err == nil {
		return "confirmed"
	}
	// A failed Send/Flush may already have been applied on the server.
	return "uncertain"
}

func convertForClickHouse(v any, destType, source, target string) (any, int, error) {
	destType = strings.TrimSpace(destType)
	if v == nil {
		if strings.HasPrefix(strings.ToUpper(destType), "NULLABLE") || strings.Contains(strings.ToUpper(destType), "NULLABLE") {
			return nil, 8, nil
		}
		return nil, 0, fmt.Errorf("字段 %s → %s 的值为空，但目标列 %s 不能为 NULL", source, target, destType)
	}
	if b, ok := v.([]byte); ok {
		v = string(b)
	}
	upper := strings.ToUpper(destType)
	switch {
	case strings.Contains(upper, "DECIMAL") || strings.Contains(upper, "NUMERIC"):
		d, err := decimalFrom(v)
		if err != nil {
			return nil, 0, fmt.Errorf("字段 %s → %s 无法作为 DECIMAL 写入：%w", source, target, err)
		}
		prec, scale := parseCHDecimal(destType)
		if prec > 0 {
			truncated := d.Truncate(int32(scale))
			if !d.Equal(truncated) {
				return nil, 0, fmt.Errorf("字段 %s → %s 的值 %s 无法在目标 DECIMAL(%d,%d) 中精确表示，已拒绝静默四舍五入", source, target, d.String(), prec, scale)
			}
			maxIntDigits := prec - scale
			intPart := d.Truncate(0).Abs().Coefficient()
			if intPart != nil && intPart.Cmp(pow10(maxIntDigits)) >= 0 {
				return nil, 0, fmt.Errorf("字段 %s → %s 的值 %s 超出目标 DECIMAL(%d,%d)", source, target, d.String(), prec, scale)
			}
			d = truncated
		}
		return d, 16, nil
	case strings.Contains(upper, "INT"):
		n, err := intFrom(v)
		if err != nil {
			return nil, 0, fmt.Errorf("字段 %s → %s 无法作为整数写入：%w", source, target, err)
		}
		if err := checkIntRange(upper, n); err != nil {
			return nil, 0, fmt.Errorf("字段 %s → %s：%w", source, target, err)
		}
		return n, 8, nil
	case strings.Contains(upper, "FLOAT") || strings.Contains(upper, "DOUBLE"):
		return nil, 0, fmt.Errorf("字段 %s → %s 的目标类型是浮点（%s）。默认拒绝将结果写入浮点列，以免财务精度丢失", source, target, destType)
	case strings.Contains(upper, "DATE") && !strings.Contains(upper, "TIME"):
		tm, err := timeFrom(v, false)
		if err != nil {
			return nil, 0, fmt.Errorf("字段 %s → %s 无法作为日期写入：%w", source, target, err)
		}
		return tm, 8, nil
	case strings.Contains(upper, "TIME"):
		tm, err := timeFrom(v, true)
		if err != nil {
			return nil, 0, fmt.Errorf("字段 %s → %s 无法作为时间戳写入：%w", source, target, err)
		}
		return tm, 16, nil
	case strings.Contains(upper, "BOOL"):
		b, err := boolFrom(v)
		if err != nil {
			return nil, 0, err
		}
		return b, 1, nil
	default:
		s := fmt.Sprint(v)
		return s, len(s) + 8, nil
	}
}

func decimalFrom(v any) (decimal.Decimal, error) {
	switch t := v.(type) {
	case decimal.Decimal:
		return t, nil
	case duckdb.Decimal:
		if t.Value == nil {
			return decimal.Zero, nil
		}
		return decimal.NewFromBigInt(t.Value, -int32(t.Scale)), nil
	case string:
		return decimal.NewFromString(t)
	case []byte:
		return decimal.NewFromString(string(t))
	case int64:
		return decimal.NewFromInt(t), nil
	case int32:
		return decimal.NewFromInt(int64(t)), nil
	case *big.Int:
		return decimal.NewFromBigInt(t, 0), nil
	case float64, float32:
		return decimal.Decimal{}, fmt.Errorf("值是浮点数，禁止用于财务金额")
	default:
		// duckdb may use a driver-specific decimal; fmt.Sprint then parse
		s := strings.TrimSpace(fmt.Sprint(v))
		if s == "" {
			return decimal.Decimal{}, fmt.Errorf("空值")
		}
		return decimal.NewFromString(s)
	}
}

func intFrom(v any) (int64, error) {
	switch t := v.(type) {
	case int64:
		return t, nil
	case int32:
		return int64(t), nil
	case int:
		return int64(t), nil
	case uint64:
		if t > uint64(^uint64(0)>>1) {
			return 0, fmt.Errorf("无符号整数溢出")
		}
		return int64(t), nil
	case string:
		var n int64
		_, err := fmt.Sscan(t, &n)
		return n, err
	case float64, float32:
		return 0, fmt.Errorf("不能把浮点值当作整数写入")
	default:
		var n int64
		_, err := fmt.Sscan(fmt.Sprint(v), &n)
		return n, err
	}
}

func normalizeCHType(t string) string {
	u := strings.ToUpper(strings.TrimSpace(t))
	for {
		changed := false
		for _, wrap := range []string{"NULLABLE", "LOWCARDINALITY"} {
			prefix := wrap + "("
			if strings.HasPrefix(u, prefix) && strings.HasSuffix(u, ")") {
				u = strings.TrimSpace(u[len(prefix) : len(u)-1])
				changed = true
			}
		}
		if !changed {
			break
		}
	}
	return u
}

func checkIntRange(chType string, n int64) error {
	base := normalizeCHType(chType)
	switch base {
	case "INT8", "TINYINT":
		if n < -128 || n > 127 {
			return fmt.Errorf("值 %d 超出 Int8 范围", n)
		}
	case "INT16", "SMALLINT":
		if n < -32768 || n > 32767 {
			return fmt.Errorf("值 %d 超出 Int16 范围", n)
		}
	case "INT32", "INT":
		if n < -2147483648 || n > 2147483647 {
			return fmt.Errorf("值 %d 超出 Int32 范围", n)
		}
	case "UINT8":
		if n < 0 || n > 255 {
			return fmt.Errorf("值 %d 超出 UInt8 范围", n)
		}
	case "UINT16":
		if n < 0 || n > 65535 {
			return fmt.Errorf("值 %d 超出 UInt16 范围", n)
		}
	case "UINT32":
		if n < 0 || n > 4294967295 {
			return fmt.Errorf("值 %d 超出 UInt32 范围", n)
		}
	case "UINT64":
		if n < 0 {
			return fmt.Errorf("值 %d 不能写入无符号整数列", n)
		}
	}
	return nil
}

func timeFrom(v any, ts bool) (time.Time, error) {
	switch t := v.(type) {
	case time.Time:
		return t, nil
	case string:
		layouts := []string{"2006-01-02", time.RFC3339, "2006-01-02 15:04:05", "2006-01-02T15:04:05"}
		for _, l := range layouts {
			if tm, err := time.Parse(l, t); err == nil {
				return tm, nil
			}
		}
		return time.Time{}, fmt.Errorf("无法解析时间 %q", t)
	default:
		return time.Time{}, fmt.Errorf("不支持的时间类型 %T", v)
	}
}

func boolFrom(v any) (bool, error) {
	switch t := v.(type) {
	case bool:
		return t, nil
	default:
		return false, fmt.Errorf("不是布尔值")
	}
}

func parseCHDecimal(t string) (prec, scale int) {
	u := strings.ToUpper(t)
	i := strings.Index(u, "DECIMAL(")
	if i < 0 {
		i = strings.Index(u, "NUMERIC(")
	}
	if i < 0 {
		return 0, 0
	}
	u = u[i:]
	start := strings.Index(u, "(")
	end := strings.Index(u, ")")
	if start < 0 || end <= start {
		return 0, 0
	}
	parts := strings.Split(u[start+1:end], ",")
	if len(parts) != 2 {
		return 0, 0
	}
	fmt.Sscan(strings.TrimSpace(parts[0]), &prec)
	fmt.Sscan(strings.TrimSpace(parts[1]), &scale)
	return prec, scale
}

func pow10(n int) *big.Int {
	if n <= 0 {
		return big.NewInt(1)
	}
	return new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(n)), nil)
}

func rejectIdent(s string) error {
	if s == "" {
		return fmt.Errorf("不能为空")
	}
	for _, r := range s {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '_' {
			continue
		}
		return fmt.Errorf("%q 不是安全的标识符", s)
	}
	return nil
}

func quoteCHIdents(names []string) string {
	out := make([]string, 0, len(names))
	for _, n := range names {
		out = append(out, "`"+strings.ReplaceAll(n, "`", "``")+"`")
	}
	return strings.Join(out, ", ")
}

// PingClickHouse tests a resolved ClickHouse connection without writing data.
func PingClickHouse(ctx context.Context, cfg connection.Resolved) error {
	conn, err := openClickHouse(ctx, cfg)
	if err != nil {
		return err
	}
	return conn.Close()
}
