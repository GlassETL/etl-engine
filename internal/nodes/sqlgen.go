package nodes

import (
	"encoding/json"
	"fmt"
	"strings"

	eng "github.com/GlassETL/etl-engine/internal/engine/duckdb"
)

func quoteIdent(name string) (string, error) {
	return eng.QuoteIdent(name)
}

func quoteString(s string) (string, error) {
	return eng.QuoteString(s)
}

func sqlValue(v any) (string, error) {
	if v == nil {
		return "NULL", nil
	}
	switch t := v.(type) {
	case bool:
		if t {
			return "TRUE", nil
		}
		return "FALSE", nil
	case json.Number:
		return t.String(), nil
	case string:
		return quoteString(t)
	case float64, float32:
		return "", fmt.Errorf("财务或数值字面量不能使用浮点类型，请使用整数或十进制字符串")
	default:
		switch n := v.(type) {
		case int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64:
			return fmt.Sprint(n), nil
		}
		return "", fmt.Errorf("不支持的字面量类型 %T", v)
	}
}

func decodeConfig(raw json.RawMessage, dest any) error {
	if len(raw) == 0 {
		raw = []byte(`{}`)
	}
	dec := json.NewDecoder(strings.NewReader(string(raw)))
	dec.UseNumber()
	if err := dec.Decode(dest); err != nil {
		return fmt.Errorf("无法解析节点配置：%w", err)
	}
	return nil
}

func inputTable(inputs map[string]string, port string) (string, error) {
	name, ok := inputs[port]
	if !ok || name == "" {
		return "", fmt.Errorf("缺少输入端口 %s 的数据表", port)
	}
	return quoteIdent(name)
}
