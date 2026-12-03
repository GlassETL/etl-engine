package workflow

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
)

// Document is a loaded workflow plus the file location used for path resolution.
type Document struct {
	Workflow    *Workflow
	Raw         any
	SourcePath  string
	SourceDir   string
	SourceBytes []byte
}

// LoadFile reads a workflow JSON file using json.Number to preserve numeric literals.
func LoadFile(path string) (*Document, error) {
	abs, err := filepath.Abs(path)
	if err != nil {
		return nil, Error{Code: "WORKFLOW_READ", Message: fmt.Sprintf("无法解析工作流路径 %s：%v", path, err), Path: path}
	}
	data, err := os.ReadFile(abs)
	if err != nil {
		return nil, Error{Code: "WORKFLOW_READ", Message: fmt.Sprintf("无法读取工作流文件：%v", err), Path: abs}
	}
	doc, err := Load(bytes.NewReader(data))
	if err != nil {
		return nil, err
	}
	doc.SourcePath = abs
	doc.SourceDir = filepath.Dir(abs)
	doc.SourceBytes = data
	return doc, nil
}

// Load decodes a workflow JSON document from r.
func Load(r io.Reader) (*Document, error) {
	data, err := io.ReadAll(r)
	if err != nil {
		return nil, Error{Code: "WORKFLOW_READ", Message: fmt.Sprintf("无法读取工作流内容：%v", err)}
	}
	raw, err := decodeUseNumber(bytes.NewReader(data))
	if err != nil {
		return nil, Error{Code: "WORKFLOW_JSON", Message: fmt.Sprintf("工作流不是合法 JSON：%v", err)}
	}
	var wf Workflow
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	if err := dec.Decode(&wf); err != nil {
		return nil, Error{Code: "WORKFLOW_JSON", Message: fmt.Sprintf("无法解析工作流结构：%v", err)}
	}
	return &Document{Workflow: &wf, Raw: raw, SourceBytes: data}, nil
}

func decodeUseNumber(r io.Reader) (any, error) {
	dec := json.NewDecoder(r)
	dec.UseNumber()
	var raw any
	if err := dec.Decode(&raw); err != nil {
		return nil, err
	}
	return raw, nil
}
