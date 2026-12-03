package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
)

func writeParquet(ctx context.Context, sess *Session, node, selectSQL, dest string) error {
	if err := os.MkdirAll(filepath.Dir(dest), 0o755); err != nil {
		return opErr(node, "mkdir_parquet", err)
	}
	tmp := dest + ".tmp"
	_ = os.Remove(tmp)
	_ = os.Remove(dest)
	if err := rejectSQLLiteral(tmp); err != nil {
		return opErr(node, "validate_tmp_path", err)
	}
	q := fmt.Sprintf(`COPY (%s) TO '%s' (FORMAT PARQUET, COMPRESSION ZSTD)`, selectSQL, sqlQuote(tmp))
	if err := sess.Exec(ctx, node, "copy_parquet", q); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	if err := os.Rename(tmp, dest); err != nil {
		_ = os.Remove(tmp)
		return opErr(node, "rename_parquet", err)
	}
	return nil
}

func parquetRelation(path string) (string, error) {
	abs, err := filepath.Abs(path)
	if err != nil {
		return "", err
	}
	if err := rejectSQLLiteral(abs); err != nil {
		return "", err
	}
	return fmt.Sprintf("SELECT * FROM read_parquet('%s')", sqlQuote(abs)), nil
}

// RunCSVToParquet loads the sample CSV, aggregates in DuckDB, writes ZSTD Parquet,
// and reads the file back to confirm DECIMAL and SKU values.
func RunCSVToParquet(ctx context.Context, sess *Session, csvPath, parquetPath string) ([]SalesRow, int64, error) {
	const node = "sink.parquet"
	t := startTimer()
	if err := loadOrdersCSV(ctx, sess, csvPath); err != nil {
		return nil, t.ms(), err
	}
	if err := writeParquet(ctx, sess, node, aggregateSQL, parquetPath); err != nil {
		return nil, t.ms(), err
	}
	rel, err := parquetRelation(parquetPath)
	if err != nil {
		return nil, t.ms(), opErr(node, "parquet_relation", err)
	}
	got, err := querySalesFrom(ctx, sess, node, rel)
	if err != nil {
		return nil, t.ms(), err
	}
	if err := compareSales(got, ExpectedSalesFromSample()); err != nil {
		return got, t.ms(), opErr(node, "compare_expected", err)
	}
	return got, t.ms(), nil
}

// ReadParquetIndependent opens a brand-new DuckDB instance (no shared session)
// and reads a previously written Parquet file.
func ReadParquetIndependent(ctx context.Context, workDir, parquetPath string) ([]SalesRow, error) {
	sess, err := OpenSession(ctx, SessionConfig{WorkDir: workDir})
	if err != nil {
		return nil, err
	}
	defer sess.Close()
	rel, err := parquetRelation(parquetPath)
	if err != nil {
		return nil, opErr("reopen.parquet", "parquet_relation", err)
	}
	return querySalesFrom(ctx, sess, "reopen.parquet", rel)
}
