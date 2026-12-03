package duckdb

import (
	"fmt"
	"strings"
	"unicode"
)

// QuoteIdent wraps a DuckDB identifier in double quotes.
func QuoteIdent(name string) (string, error) {
	if err := ValidateIdent(name); err != nil {
		return "", err
	}
	return `"` + strings.ReplaceAll(name, `"`, `""`) + `"`, nil
}

// ValidateIdent rejects empty or NUL-containing identifiers.
func ValidateIdent(name string) error {
	if strings.TrimSpace(name) == "" {
		return fmt.Errorf("标识符不能为空")
	}
	if strings.ContainsRune(name, 0) {
		return fmt.Errorf("标识符包含非法空字符")
	}
	return nil
}

// QuoteString wraps a literal in single quotes.
func QuoteString(s string) (string, error) {
	if strings.ContainsRune(s, 0) {
		return "", fmt.Errorf("字符串字面量包含非法空字符")
	}
	return "'" + strings.ReplaceAll(s, "'", "''") + "'", nil
}

// MustIdent is QuoteIdent for values already validated by the workflow protocol.
func MustIdent(name string) string {
	q, err := QuoteIdent(name)
	if err != nil {
		return `""`
	}
	return q
}

// TableName builds a stable materialized table name for a node output port.
func TableName(nodeID, port string) string {
	return "n_" + sanitizePart(nodeID) + "_" + sanitizePart(port)
}

func sanitizePart(s string) string {
	var b strings.Builder
	for _, r := range s {
		if unicode.IsLetter(r) || unicode.IsDigit(r) || r == '_' || r == '-' {
			b.WriteRune(r)
		} else {
			b.WriteByte('_')
		}
	}
	if b.Len() == 0 {
		return "x"
	}
	return b.String()
}
