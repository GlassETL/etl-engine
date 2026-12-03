package workflow

import (
	"fmt"
	"strings"
)

// Error is a structured validation or load failure with a stable code and Chinese message.
type Error struct {
	Code    string `json:"code"`
	Message string `json:"message"`
	NodeID  string `json:"node_id,omitempty"`
	Edge    string `json:"edge,omitempty"`
	Path    string `json:"path,omitempty"`
}

func (e Error) Error() string {
	var b strings.Builder
	b.WriteString(e.Code)
	b.WriteString(": ")
	b.WriteString(e.Message)
	if e.NodeID != "" {
		b.WriteString("（节点 ")
		b.WriteString(e.NodeID)
		b.WriteString("）")
	}
	if e.Path != "" {
		b.WriteString(" @ ")
		b.WriteString(e.Path)
	}
	return b.String()
}

// ErrorList is a non-empty collection of validation errors.
type ErrorList []Error

func (l ErrorList) Error() string {
	if len(l) == 0 {
		return ""
	}
	if len(l) == 1 {
		return l[0].Error()
	}
	parts := make([]string, 0, len(l))
	for _, e := range l {
		parts = append(parts, e.Error())
	}
	return fmt.Sprintf("发现 %d 个校验错误：\n%s", len(l), strings.Join(parts, "\n"))
}

func (l ErrorList) codes() map[string]int {
	m := make(map[string]int)
	for _, e := range l {
		m[e.Code]++
	}
	return m
}

func hasCode(err error, code string) bool {
	switch v := err.(type) {
	case Error:
		return v.Code == code
	case ErrorList:
		for _, e := range v {
			if e.Code == code {
				return true
			}
		}
	}
	return false
}
