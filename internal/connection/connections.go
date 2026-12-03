package connection

import (
	"encoding/json"
	"fmt"
	"os"
	"strings"
)

// File is the on-disk connections document. It must not contain raw passwords.
type File struct {
	Connections map[string]Config `json:"connections"`
}

// Config is the stored connection description. Password comes from an env var.
type Config struct {
	Type        string `json:"type"`
	Host        string `json:"host"`
	Port        int    `json:"port"`
	Database    string `json:"database"`
	Username    string `json:"username"`
	PasswordEnv string `json:"password_env"`
}

// Resolved is a connection with the password read from the environment.
// The password must never be logged or written to a report.
type Resolved struct {
	ID       string
	Config   Config
	Password string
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
	for id, cfg := range doc.Connections {
		if cfg.Type == "" || cfg.Host == "" {
			return nil, fmt.Errorf("连接 %s 缺少 type 或 host", id)
		}
		if strings.Contains(strings.ToLower(string(data)), "\"password\"") && cfg.PasswordEnv == "" {
			// Heuristic: reject files that embed a password field.
			return nil, fmt.Errorf("连接配置不能写入明文密码，请使用 password_env 引用环境变量")
		}
	}
	return &doc, nil
}

// Resolve reads secrets from the environment. Missing env vars become empty passwords.
func (f *File) Resolve() (map[string]Resolved, error) {
	out := make(map[string]Resolved, len(f.Connections))
	for id, cfg := range f.Connections {
		pass := ""
		if cfg.PasswordEnv != "" {
			pass = os.Getenv(cfg.PasswordEnv)
		}
		out[id] = Resolved{ID: id, Config: cfg, Password: pass}
	}
	return out, nil
}

// Lookup returns a resolved connection by ID.
func Lookup(all map[string]Resolved, id, typ string) (Resolved, error) {
	c, ok := all[id]
	if !ok {
		return Resolved{}, fmt.Errorf("未找到连接 %s。请通过 --connections 提供连接配置", id)
	}
	if typ != "" && c.Config.Type != typ {
		return Resolved{}, fmt.Errorf("连接 %s 的类型是 %s，不是 %s", id, c.Config.Type, typ)
	}
	return c, nil
}

// Addr returns host:port.
func (c Resolved) Addr() string {
	port := c.Config.Port
	if port == 0 {
		port = 9000
	}
	return fmt.Sprintf("%s:%d", c.Config.Host, port)
}

// Redacted returns a log-safe summary without secrets.
func (c Resolved) Redacted() string {
	return fmt.Sprintf("%s@%s/%s", c.Config.Username, c.Addr(), c.Config.Database)
}
