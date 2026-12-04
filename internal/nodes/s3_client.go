package nodes

import (
	"context"
	"fmt"
	"net/url"
	"strings"

	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"

	"github.com/GlassETL/etl-engine/internal/connection"
)

func s3Compatible(typ string) bool {
	t := strings.ToLower(strings.TrimSpace(typ))
	return t == "s3" || t == "rustfs"
}

func openS3(cfg connection.Resolved) (*minio.Client, error) {
	endpoint, secure, err := s3Endpoint(cfg)
	if err != nil {
		return nil, err
	}
	if cfg.AccessKey == "" || cfg.SecretKey == "" {
		return nil, fmt.Errorf("S3 兼容连接缺少访问密钥。请使用 access_key_env 与 secret_key_env（%s）", cfg.Redacted())
	}
	region := cfg.Config.Region
	if region == "" {
		region = "us-east-1"
	}
	pathStyle := true
	if cfg.Config.PathStyle != nil {
		pathStyle = *cfg.Config.PathStyle
	}
	opts := &minio.Options{
		Creds:  credentials.NewStaticV4(cfg.AccessKey, cfg.SecretKey, ""),
		Secure: secure,
		Region: region,
	}
	if pathStyle {
		opts.BucketLookup = minio.BucketLookupPath
	}
	cli, err := minio.New(endpoint, opts)
	if err != nil {
		return nil, fmt.Errorf("无法打开 S3 兼容连接（%s）：%w", cfg.Redacted(), err)
	}
	return cli, nil
}

func s3Endpoint(cfg connection.Resolved) (endpoint string, secure bool, err error) {
	raw := strings.TrimSpace(cfg.Config.Endpoint)
	if raw == "" {
		if cfg.Config.Host == "" {
			return "", false, fmt.Errorf("S3 兼容连接缺少 endpoint 或 host")
		}
		raw = cfg.Addr()
	}
	if strings.Contains(raw, "://") {
		u, perr := url.Parse(raw)
		if perr != nil {
			return "", false, fmt.Errorf("S3 endpoint 非法：%w", perr)
		}
		secure = u.Scheme == "https"
		endpoint = u.Host
		if endpoint == "" {
			return "", false, fmt.Errorf("S3 endpoint 缺少主机")
		}
		return endpoint, secure, nil
	}
	if cfg.Config.UseTLS != nil {
		secure = *cfg.Config.UseTLS
	}
	return raw, secure, nil
}

func s3Bucket(cfg connection.Resolved, override string) (string, error) {
	b := strings.TrimSpace(override)
	if b == "" {
		b = strings.TrimSpace(cfg.Config.Bucket)
	}
	if b == "" {
		return "", fmt.Errorf("请填写对象存储桶名称")
	}
	if err := rejectBucketName(b); err != nil {
		return "", err
	}
	return b, nil
}

func rejectBucketName(s string) error {
	if len(s) < 3 || len(s) > 63 {
		return fmt.Errorf("桶名称长度必须在 3 到 63 之间")
	}
	for i, r := range s {
		ok := (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') || r == '-' || r == '.'
		if !ok {
			return fmt.Errorf("桶名称 %q 非法，仅允许小写字母、数字、连字符和点", s)
		}
		if (i == 0 || i == len(s)-1) && (r == '-' || r == '.') {
			return fmt.Errorf("桶名称不能以连字符或点开头或结尾")
		}
	}
	return nil
}

func expandObjectKey(key, runID, nodeID string) string {
	repl := strings.NewReplacer("{run_id}", runID, "{node_id}", nodeID, "{port}", "out")
	return strings.TrimLeft(repl.Replace(key), "/")
}

// PingS3 tests a resolved S3-compatible connection without listing object contents.
func PingS3(ctx context.Context, cfg connection.Resolved) error {
	cli, err := openS3(cfg)
	if err != nil {
		return err
	}
	if cfg.Config.Bucket != "" {
		_, err := cli.BucketExists(ctx, cfg.Config.Bucket)
		if err != nil {
			return fmt.Errorf("对象存储连接测试失败（%s）：%w", cfg.Redacted(), err)
		}
		// 桶不存在时仍视为连通成功，由 EnsureBucket 或首次写入创建。
		return nil
	}
	_, err = cli.ListBuckets(ctx)
	if err != nil {
		return fmt.Errorf("对象存储连接测试失败（%s）：%w", cfg.Redacted(), err)
	}
	return nil
}

func minioGetOptions() minio.GetObjectOptions { return minio.GetObjectOptions{} }

func minioPutOptions(contentType string) minio.PutObjectOptions {
	return minio.PutObjectOptions{ContentType: contentType}
}

func minioCopySrc(bucket, key string) minio.CopySrcOptions {
	return minio.CopySrcOptions{Bucket: bucket, Object: key}
}

func minioCopyDest(bucket, key string) minio.CopyDestOptions {
	return minio.CopyDestOptions{Bucket: bucket, Object: key}
}

func minioRemoveOptions() minio.RemoveObjectOptions { return minio.RemoveObjectOptions{} }

// EnsureBucket creates the bucket if it does not already exist.
func EnsureBucket(ctx context.Context, cfg connection.Resolved, bucket string) error {
	if bucket == "" {
		bucket = cfg.Config.Bucket
	}
	b, err := s3Bucket(cfg, bucket)
	if err != nil {
		return err
	}
	cli, err := openS3(cfg)
	if err != nil {
		return err
	}
	ok, err := cli.BucketExists(ctx, b)
	if err != nil {
		return fmt.Errorf("检查对象存储桶失败（%s）：%w", cfg.Redacted(), err)
	}
	if ok {
		return nil
	}
	if err := cli.MakeBucket(ctx, b, minio.MakeBucketOptions{}); err != nil {
		return fmt.Errorf("创建对象存储桶失败（%s）：%w", cfg.Redacted(), err)
	}
	return nil
}
