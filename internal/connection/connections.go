package connection

import (
	"encoding/json"
	"fmt"
	"net/url"
	"os"
	"strings"
)

// File is the on-disk connections document. It must not contain raw passwords.
type File struct {
	Connections map[string]Config `json:"connections"`
}

// Config is the stored connection description. Secrets come from env vars.
type Config struct {
	Type         string `json:"type"`
	Host         string `json:"host,omitempty"`
	Port         int    `json:"port,omitempty"`
	Database     string `json:"database,omitempty"`
	Username     string `json:"username,omitempty"`
	PasswordEnv  string `json:"password_env,omitempty"`
	URIEnv       string `json:"uri_env,omitempty"`
	AppID        string `json:"app_id,omitempty"`
	AppSecretEnv string `json:"app_secret_env,omitempty"`
	BaseURL      string `json:"base_url,omitempty"`
	Endpoint     string `json:"endpoint,omitempty"`
	Region       string `json:"region,omitempty"`
	Bucket       string `json:"bucket,omitempty"`
	AccessKeyEnv string `json:"access_key_env,omitempty"`
	SecretKeyEnv string `json:"secret_key_env,omitempty"`
	PathStyle    *bool  `json:"path_style,omitempty"`
	UseTLS       *bool  `json:"use_tls,omitempty"`
}

// Resolved is a connection with secrets read from the environment.
// Secrets must never be logged or written to a report.
type Resolved struct {
	ID        string
	Config    Config
	Password  string
	URI       string
	AppSecret string
	AccessKey string
	SecretKey string
}

// LoadFile reads a connections JSON file.
func LoadFile(path string) (*File, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("无法读取连接配置：%w", err)
	}
	dec := json.NewDecoder(strings.NewReader(string(data)))
	dec.UseNumber()
	var doc File
	if err := dec.Decode(&doc); err != nil {
		return nil, fmt.Errorf("连接配置不是合法 JSON：%w", err)
	}
	if doc.Connections == nil {
		doc.Connections = map[string]Config{}
	}
	lower := strings.ToLower(string(data))
	if strings.Contains(lower, "\"password\"") {
		// allow password_env / "password_env" which does not contain the exact `"password"`
		if hasBarePasswordKey(lower) {
			return nil, fmt.Errorf("连接配置不能写入明文密码，请使用 password_env 或 uri_env 引用环境变量")
		}
	}
	if strings.Contains(lower, "\"app_secret\"") && !strings.Contains(lower, "\"app_secret_env\"") {
		return nil, fmt.Errorf("连接配置不能写入明文 app_secret，请使用 app_secret_env")
	}
	if hasBareKey(lower, "access_key") {
		return nil, fmt.Errorf("连接配置不能写入明文 access_key，请使用 access_key_env")
	}
	if hasBareKey(lower, "secret_key") {
		return nil, fmt.Errorf("连接配置不能写入明文 secret_key，请使用 secret_key_env")
	}
	for id, cfg := range doc.Connections {
		if err := validateConfig(id, cfg); err != nil {
			return nil, err
		}
	}
	return &doc, nil
}

func hasBarePasswordKey(lower string) bool {
	return hasBareKey(lower, "password")
}

func hasBareKey(lower, key string) bool {
	for _, pat := range []string{"\"" + key + "\":", "\"" + key + "\" :"} {
		if strings.Contains(lower, pat) {
			return true
		}
	}
	return false
}

func validateConfig(id string, cfg Config) error {
	if cfg.Type == "" {
		return fmt.Errorf("连接 %s 缺少 type", id)
	}
	switch strings.ToLower(cfg.Type) {
	case "clickhouse", "mysql":
		if cfg.Host == "" {
			return fmt.Errorf("连接 %s 缺少 host", id)
		}
	case "mongodb":
		if cfg.URIEnv == "" && cfg.Host == "" {
			return fmt.Errorf("连接 %s 请提供 host 或 uri_env", id)
		}
	case "feishu":
		if cfg.AppID == "" || cfg.AppSecretEnv == "" {
			return fmt.Errorf("连接 %s 需要 app_id 和 app_secret_env", id)
		}
	case "s3", "rustfs":
		if cfg.Endpoint == "" && cfg.Host == "" && cfg.URIEnv == "" {
			return fmt.Errorf("连接 %s 需要 endpoint 或 host", id)
		}
		if cfg.AccessKeyEnv == "" || cfg.SecretKeyEnv == "" {
			return fmt.Errorf("连接 %s 需要 access_key_env 与 secret_key_env", id)
		}
	default:
		if cfg.Host == "" && cfg.URIEnv == "" {
			return fmt.Errorf("连接 %s 缺少 host", id)
		}
	}
	return nil
}

// Resolve reads secrets from the environment.
func (f *File) Resolve() (map[string]Resolved, error) {
	out := make(map[string]Resolved, len(f.Connections))
	for id, cfg := range f.Connections {
		r := Resolved{ID: id, Config: cfg}
		if cfg.PasswordEnv != "" {
			r.Password = os.Getenv(cfg.PasswordEnv)
		}
		if cfg.URIEnv != "" {
			r.URI = os.Getenv(cfg.URIEnv)
		}
		if cfg.AppSecretEnv != "" {
			r.AppSecret = os.Getenv(cfg.AppSecretEnv)
		}
		if cfg.AccessKeyEnv != "" {
			r.AccessKey = os.Getenv(cfg.AccessKeyEnv)
		}
		if cfg.SecretKeyEnv != "" {
			r.SecretKey = os.Getenv(cfg.SecretKeyEnv)
		}
		out[id] = r
	}
	return out, nil
}

// Lookup returns a resolved connection by ID.
func Lookup(all map[string]Resolved, id, typ string) (Resolved, error) {
	c, ok := all[id]
	if !ok {
		return Resolved{}, fmt.Errorf("未找到连接 %s。请通过 --connections 提供连接配置", id)
	}
	if typ != "" && !strings.EqualFold(c.Config.Type, typ) {
		if !s3CompatibleType(typ) || !s3CompatibleType(c.Config.Type) {
			return Resolved{}, fmt.Errorf("连接 %s 的类型是 %s，不是 %s", id, c.Config.Type, typ)
		}
	}
	return c, nil
}

// DefaultPort returns the conventional port for a connection type.
func DefaultPort(typ string) int {
	switch strings.ToLower(typ) {
	case "clickhouse":
		return 9000
	case "mysql":
		return 3306
	case "mongodb":
		return 27017
	case "feishu":
		return 443
	case "s3", "rustfs":
		return 9000
	default:
		return 0
	}
}

func s3CompatibleType(typ string) bool {
	t := strings.ToLower(strings.TrimSpace(typ))
	return t == "s3" || t == "rustfs"
}

// Addr returns host:port, applying the type default when port is omitted.
func (c Resolved) Addr() string {
	port := c.Config.Port
	if port == 0 {
		port = DefaultPort(c.Config.Type)
	}
	return fmt.Sprintf("%s:%d", c.Config.Host, port)
}

// Redacted returns a log-safe summary without secrets.
func (c Resolved) Redacted() string {
	switch strings.ToLower(c.Config.Type) {
	case "mongodb":
		if c.Config.URIEnv != "" {
			return fmt.Sprintf("mongodb(uri_env=%s)", c.Config.URIEnv)
		}
		return fmt.Sprintf("%s@%s/%s", c.Config.Username, c.Addr(), c.Config.Database)
	case "feishu":
		base := c.BaseURL()
		return fmt.Sprintf("feishu app_id=%s base=%s", c.Config.AppID, base)
	case "s3", "rustfs":
		ep := c.Config.Endpoint
		if ep == "" {
			ep = c.Addr()
		}
		return fmt.Sprintf("%s endpoint=%s bucket=%s", c.Config.Type, ep, c.Config.Bucket)
	default:
		return fmt.Sprintf("%s@%s/%s", c.Config.Username, c.Addr(), c.Config.Database)
	}
}

// BaseURL returns the Feishu API root.
func (c Resolved) BaseURL() string {
	if c.Config.BaseURL != "" {
		return strings.TrimRight(c.Config.BaseURL, "/")
	}
	if c.Config.Host != "" {
		h := c.Config.Host
		if strings.HasPrefix(h, "http://") || strings.HasPrefix(h, "https://") {
			return strings.TrimRight(h, "/")
		}
		return "https://" + h
	}
	return "https://open.feishu.cn"
}

// MongoURI builds a client URI without logging it.
func (c Resolved) MongoURI() (string, error) {
	if c.URI != "" {
		return c.URI, nil
	}
	if c.Config.Host == "" {
		return "", fmt.Errorf("MongoDB 连接缺少 host 或 uri_env")
	}
	port := c.Config.Port
	if port == 0 {
		port = 27017
	}
	u := &url.URL{Scheme: "mongodb", Host: fmt.Sprintf("%s:%d", c.Config.Host, port)}
	if c.Config.Username != "" {
		u.User = url.UserPassword(c.Config.Username, c.Password)
	}
	if c.Config.Database != "" {
		u.Path = "/" + c.Config.Database
	}
	return u.String(), nil
}
