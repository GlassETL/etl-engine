package workflow

import (
	"encoding/json"
	"fmt"
	"path/filepath"
	"regexp"
	"strings"
)

var sizePattern = regexp.MustCompile(`(?i)^([0-9]+(?:\.[0-9]+)?)\s*(B|KB|MB|GB|TB|KiB|MiB|GiB|TiB)$`)

// ValidateSizeLiteral checks a memory or temp-directory size string such as "2GB".
func ValidateSizeLiteral(field, value string) error {
	if strings.TrimSpace(value) == "" {
		return Error{Code: "INVALID_RESOURCE", Message: fmt.Sprintf("%s 不能为空", field), Path: field}
	}
	if !sizePattern.MatchString(strings.TrimSpace(value)) {
		return Error{
			Code:    "INVALID_RESOURCE",
			Message: fmt.Sprintf("%s 格式非法（当前值 %q）。应为例如 2GB、512MiB", field, value),
			Path:    field,
		}
	}
	return nil
}

// ResolveDataPath resolves a workflow-relative path and rejects traversal outside allowed directories.
// Existence is not required; validate does not open business data files.
func ResolveDataPath(p, workflowDir string, allowedDirs []string) (string, error) {
	if strings.TrimSpace(p) == "" {
		return "", Error{Code: "INVALID_PATH", Message: "路径不能为空"}
	}
	if p != filepath.Clean(p) && looksLikeTraversal(p) {
		// Clean still used for the actual resolution; traversal is judged on the resolved path.
	}
	var abs string
	if filepath.IsAbs(p) {
		abs = filepath.Clean(p)
	} else {
		if workflowDir == "" {
			return "", Error{Code: "INVALID_PATH", Message: fmt.Sprintf("相对路径 %q 需要工作流文件目录作为基准", p), Path: p}
		}
		abs = filepath.Clean(filepath.Join(workflowDir, p))
	}
	if !isUnderAny(abs, allowedDirs) {
		return "", Error{
			Code:    "PATH_NOT_ALLOWED",
			Message: fmt.Sprintf("路径 %q 解析为 %s，超出允许访问的目录", p, abs),
			Path:    p,
		}
	}
	return abs, nil
}

func looksLikeTraversal(p string) bool {
	for _, part := range strings.Split(filepath.ToSlash(p), "/") {
		if part == ".." {
			return true
		}
	}
	return false
}

func isUnderAny(abs string, allowedDirs []string) bool {
	for _, root := range allowedDirs {
		if root == "" {
			continue
		}
		root = filepath.Clean(root)
		rel, err := filepath.Rel(root, abs)
		if err != nil {
			continue
		}
		if rel == "." || (!strings.HasPrefix(rel, ".."+string(filepath.Separator)) && rel != ".." && !strings.HasPrefix(rel, "../")) {
			return true
		}
	}
	return false
}

func collectPathFields(config json.RawMessage) ([]string, error) {
	if len(config) == 0 {
		return nil, nil
	}
	var raw any
	dec := json.NewDecoder(strings.NewReader(string(config)))
	dec.UseNumber()
	if err := dec.Decode(&raw); err != nil {
		return nil, err
	}
	var out []string
	walkPathFields(raw, &out)
	return out, nil
}

func walkPathFields(v any, out *[]string) {
	switch t := v.(type) {
	case map[string]any:
		for k, child := range t {
			if k == "path" || k == "uri" {
				if s, ok := child.(string); ok {
					*out = append(*out, s)
				}
			}
			walkPathFields(child, out)
		}
	case []any:
		for _, child := range t {
			walkPathFields(child, out)
		}
	}
}
