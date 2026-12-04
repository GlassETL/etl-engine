package nodes

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/GlassETL/etl-engine/internal/connection"
	"github.com/GlassETL/etl-engine/internal/dataset"
	"github.com/GlassETL/etl-engine/internal/node"
)

type s3Sink struct{ spec node.NodeSpec }

func newS3Sink(spec node.NodeSpec, _ *node.Definition) (node.Operator, error) {
	return &s3Sink{spec: spec}, nil
}

func (o *s3Sink) Category() string { return node.CategorySink }

func (o *s3Sink) Write(ctx context.Context, env *node.Env, inputs dataset.Inputs) (*node.WriteResult, error) {
	var cfg struct {
		Connection  string `json:"connection"`
		Bucket      string `json:"bucket"`
		Key         string `json:"key"`
		Format      string `json:"format"`
		Compression string `json:"compression"`
	}
	if err := decodeConfig(o.spec.Config, &cfg); err != nil {
		return nil, err
	}
	if cfg.Connection == "" || strings.TrimSpace(cfg.Key) == "" {
		return nil, fmt.Errorf("对象存储输出需要连接和对象键")
	}
	in, ok := inputs.First("in")
	if !ok {
		return nil, fmt.Errorf("缺少输入")
	}
	connCfg, err := connection.Lookup(env.Connections, cfg.Connection, "s3")
	if err != nil {
		return nil, err
	}
	bucket, err := s3Bucket(connCfg, cfg.Bucket)
	if err != nil {
		return nil, err
	}
	key := expandObjectKey(cfg.Key, env.RunID, o.spec.ID)
	format := strings.ToLower(strings.TrimSpace(cfg.Format))
	if format == "" {
		format = inferObjectFormat(key)
	}
	if format != "parquet" && format != "csv" {
		return nil, fmt.Errorf("对象存储输出目前支持 parquet 或 csv，收到 %s", format)
	}
	if cfg.Compression == "" {
		cfg.Compression = "zstd"
	}
	tmpDir := filepath.Join(os.TempDir(), "etl-s3-sink", env.RunID, o.spec.ID)
	if err := os.MkdirAll(tmpDir, 0o750); err != nil {
		return nil, fmt.Errorf("创建对象上传目录失败：%w", err)
	}
	defer func() { _ = os.RemoveAll(tmpDir) }()
	local := filepath.Join(tmpDir, "payload."+format)
	switch format {
	case "parquet":
		if err := env.Session.CopyToParquet(ctx, o.spec.ID, in.Reference.Name, local, cfg.Compression); err != nil {
			return nil, fmt.Errorf("准备 Parquet 对象失败：%w", err)
		}
	case "csv":
		if err := env.Session.CopyToCSV(ctx, o.spec.ID, in.Reference.Name, local, ",", true); err != nil {
			return nil, fmt.Errorf("准备 CSV 对象失败：%w", err)
		}
	}
	sum, size, err := sha256File(local)
	if err != nil {
		return nil, err
	}
	cli, err := openS3(connCfg)
	if err != nil {
		return nil, err
	}
	// Upload to a staging key, then copy to the immutable run path so a partial
	// PUT cannot be observed as the published object.
	staging := key + ".part"
	contentType := "application/octet-stream"
	if format == "csv" {
		contentType = "text/csv"
	} else if format == "parquet" {
		contentType = "application/vnd.apache.parquet"
	}
	_, err = cli.FPutObject(ctx, bucket, staging, local, minioPutOptions(contentType))
	if err != nil {
		return nil, fmt.Errorf("上传对象暂存键失败（%s）：%w", connCfg.Redacted(), err)
	}
	src := minioCopySrc(bucket, staging)
	_, err = cli.CopyObject(ctx, minioCopyDest(bucket, key), src)
	if err != nil {
		_ = cli.RemoveObject(ctx, bucket, staging, minioRemoveOptions())
		return nil, fmt.Errorf("发布对象 s3://%s/%s 失败（%s）：%w", bucket, key, connCfg.Redacted(), err)
	}
	_ = cli.RemoveObject(ctx, bucket, staging, minioRemoveOptions())
	n, err := env.Session.Count(ctx, o.spec.ID, in.Reference.Name)
	if err != nil {
		return nil, err
	}
	uri := fmt.Sprintf("s3://%s/%s", bucket, key)
	metrics := map[string]any{
		"uri":            uri,
		"sha256":         sum,
		"bytes":          size,
		"content_type":   contentType,
		"idempotent_key": key,
	}
	return &node.WriteResult{RowCount: n, URI: uri, Metrics: metrics}, nil
}

func sha256File(path string) (string, int64, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", 0, err
	}
	defer f.Close()
	h := sha256.New()
	n, err := io.Copy(h, f)
	if err != nil {
		return "", 0, err
	}
	return hex.EncodeToString(h.Sum(nil)), n, nil
}
