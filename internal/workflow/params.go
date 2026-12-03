package workflow

import (
	"encoding/json"
	"fmt"
	"math/big"
	"strings"

	"github.com/shopspring/decimal"
)

func validateParameters(params map[string]Parameter) ErrorList {
	if len(params) == 0 {
		return nil
	}
	var errs ErrorList
	for name, p := range params {
		path := "/parameters/" + name
		if !validParamName(name) {
			errs = append(errs, Error{
				Code:    "INVALID_PARAMETER",
				Message: fmt.Sprintf("参数名 %q 非法：必须以字母开头，只能包含字母、数字或下划线", name),
				Path:    path,
			})
		}
		switch p.Type {
		case "string", "integer", "decimal", "boolean", "date", "timestamp":
		default:
			errs = append(errs, Error{
				Code:    "INVALID_PARAMETER",
				Message: fmt.Sprintf("参数 %s 的类型 %q 不受支持，必须是明确的 string、integer、decimal、boolean、date 或 timestamp", name, p.Type),
				Path:    path + "/type",
			})
			continue
		}
		if p.Value != nil {
			if err := checkParamValue(name, p.Type, p.Value, path+"/value"); err != nil {
				errs = append(errs, err.(Error))
			}
		}
		if p.Default != nil {
			if err := checkParamValue(name, p.Type, p.Default, path+"/default"); err != nil {
				errs = append(errs, err.(Error))
			}
		}
	}
	return errs
}

func validParamName(name string) bool {
	if name == "" {
		return false
	}
	for i, r := range name {
		if i == 0 {
			if r < 'A' || (r > 'Z' && r < 'a') || r > 'z' {
				return false
			}
			continue
		}
		if r == '_' || (r >= '0' && r <= '9') || (r >= 'A' && r <= 'Z') || (r >= 'a' && r <= 'z') {
			continue
		}
		return false
	}
	return true
}

func checkParamValue(name, typ string, v any, path string) error {
	switch typ {
	case "string":
		if _, ok := v.(string); !ok {
			return Error{Code: "INVALID_PARAMETER", Message: fmt.Sprintf("参数 %s 的类型为 string，值必须是字符串", name), Path: path}
		}
	case "boolean":
		if _, ok := v.(bool); !ok {
			return Error{Code: "INVALID_PARAMETER", Message: fmt.Sprintf("参数 %s 的类型为 boolean，值必须是 true 或 false", name), Path: path}
		}
	case "integer":
		n, err := asJSONNumber(v)
		if err != nil {
			return Error{Code: "INVALID_PARAMETER", Message: fmt.Sprintf("参数 %s 的类型为 integer，值必须是整数（不能用浮点精度表示）", name), Path: path}
		}
		if err := parseExactInteger(n); err != nil {
			return Error{Code: "INVALID_PARAMETER", Message: fmt.Sprintf("参数 %s 的整数值 %s 非法：%v", name, n, err), Path: path}
		}
	case "decimal":
		s, err := asDecimalLiteral(v)
		if err != nil {
			return Error{Code: "INVALID_PARAMETER", Message: fmt.Sprintf("参数 %s 的类型为 decimal，值必须是十进制字符串或数字字面量，不能先转成浮点数", name), Path: path}
		}
		if _, err := decimal.NewFromString(s); err != nil {
			return Error{Code: "INVALID_PARAMETER", Message: fmt.Sprintf("参数 %s 的小数值 %q 无法解析", name, s), Path: path}
		}
	case "date":
		s, ok := v.(string)
		if !ok || !validDate(s) {
			return Error{Code: "INVALID_PARAMETER", Message: fmt.Sprintf("参数 %s 的类型为 date，值必须是 YYYY-MM-DD 格式的字符串", name), Path: path}
		}
	case "timestamp":
		s, ok := v.(string)
		if !ok || !validTimestamp(s) {
			return Error{Code: "INVALID_PARAMETER", Message: fmt.Sprintf("参数 %s 的类型为 timestamp，值必须是 RFC3339 或 YYYY-MM-DD HH:MM:SS 格式的字符串", name), Path: path}
		}
	}
	return nil
}

func asJSONNumber(v any) (json.Number, error) {
	switch n := v.(type) {
	case json.Number:
		return n, nil
	case string:
		// integer parameters must not be quoted; reject to keep types explicit
		return "", fmt.Errorf("string")
	case float64:
		return "", fmt.Errorf("float64")
	default:
		return "", fmt.Errorf("%T", v)
	}
}

func parseExactInteger(n json.Number) error {
	s := string(n)
	if strings.ContainsAny(s, ".eE") {
		return fmt.Errorf("不是整数")
	}
	if _, ok := new(big.Int).SetString(s, 10); !ok {
		return fmt.Errorf("超出可解析整数范围或格式错误")
	}
	return nil
}

func asDecimalLiteral(v any) (string, error) {
	switch n := v.(type) {
	case json.Number:
		return n.String(), nil
	case string:
		return n, nil
	case float64:
		return "", fmt.Errorf("float64")
	default:
		return "", fmt.Errorf("%T", v)
	}
}

func validDate(s string) bool {
	if len(s) != 10 || s[4] != '-' || s[7] != '-' {
		return false
	}
	for i, r := range s {
		if i == 4 || i == 7 {
			continue
		}
		if r < '0' || r > '9' {
			return false
		}
	}
	return true
}

func validTimestamp(s string) bool {
	if validDate(s) && len(s) == 10 {
		return false
	}
	if len(s) >= 19 && s[4] == '-' && s[7] == '-' && (s[10] == 'T' || s[10] == ' ') && s[13] == ':' && s[16] == ':' {
		return true
	}
	return strings.Contains(s, "T") && len(s) >= 20
}
