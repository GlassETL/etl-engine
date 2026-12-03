package nodes

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/shopspring/decimal"
	"github.com/xuri/excelize/v2"

	"github.com/GlassETL/etl-engine/internal/dataset"
	"github.com/GlassETL/etl-engine/internal/node"
	"github.com/GlassETL/etl-engine/internal/workflow"
)

type excelSource struct{ spec node.NodeSpec }

func newExcelSource(spec node.NodeSpec, _ *node.Definition) (node.Operator, error) {
	return &excelSource{spec: spec}, nil
}

func (o *excelSource) Category() string { return node.CategorySource }

func (o *excelSource) Prepare(ctx context.Context, env *node.Env) (dataset.Outputs, error) {
	var cfg struct {
		Path    string `json:"path"`
		Sheet   string `json:"sheet"`
		Header  *bool  `json:"header"`
		Columns []struct {
			Name     string `json:"name"`
			Type     string `json:"type"`
			Nullable *bool  `json:"nullable"`
		} `json:"columns"`
	}
	if err := decodeConfig(o.spec.Config, &cfg); err != nil {
		return nil, err
	}
	abs, err := workflow.ResolveDataPath(cfg.Path, env.WorkflowDir, append([]string{env.WorkflowDir}, env.AllowedDirs...))
	if err != nil {
		return nil, err
	}
	header := true
	if cfg.Header != nil {
		header = *cfg.Header
	}
	f, err := excelize.OpenFile(abs)
	if err != nil {
		return nil, fmt.Errorf("无法打开 Excel 文件：%w", err)
	}
	defer f.Close()
	sheet := cfg.Sheet
	if sheet == "" {
		list := f.GetSheetList()
		if len(list) == 0 {
			return nil, fmt.Errorf("Excel 文件没有工作表")
		}
		sheet = list[0]
	}
	rows, err := f.GetRows(sheet)
	if err != nil {
		return nil, fmt.Errorf("读取工作表 %s 失败：%w", sheet, err)
	}
	if len(rows) == 0 {
		return nil, fmt.Errorf("工作表 %s 没有数据", sheet)
	}
	var names []string
	start := 0
	if header {
		names = make([]string, len(rows[0]))
		for i, v := range rows[0] {
			names[i] = strings.TrimSpace(v)
			if names[i] == "" {
				names[i] = fmt.Sprintf("col_%d", i+1)
			}
		}
		start = 1
	} else {
		width := 0
		for _, r := range rows {
			if len(r) > width {
				width = len(r)
			}
		}
		for i := 0; i < width; i++ {
			names = append(names, fmt.Sprintf("col_%d", i+1))
		}
	}
	schema, err := schemaFromExcel(names, cfg.Columns)
	if err != nil {
		return nil, err
	}
	var data [][]any
	for i := start; i < len(rows); i++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		r := rows[i]
		row := make([]any, len(schema.Fields))
		empty := true
		for j, fdef := range schema.Fields {
			var raw string
			if j < len(r) {
				raw = r[j]
			}
			if strings.TrimSpace(raw) != "" {
				empty = false
			}
			val, err := excelCell(raw, fdef)
			if err != nil {
				return nil, fmt.Errorf("第 %d 行字段 %s：%w", i+1, fdef.Name, err)
			}
			row[j] = val
		}
		if empty {
			continue
		}
		data = append(data, row)
	}
	return loadRecords(ctx, env, o.spec.ID, "out", schema, data)
}

func schemaFromExcel(names []string, cols []struct {
	Name     string `json:"name"`
	Type     string `json:"type"`
	Nullable *bool  `json:"nullable"`
}) (dataset.Schema, error) {
	if len(cols) > 0 {
		s, err := columnTypes(cols)
		if err != nil {
			return s, err
		}
		return s, nil
	}
	var s dataset.Schema
	for _, n := range names {
		s.Fields = append(s.Fields, dataset.Field{Name: n, Type: "VARCHAR", Nullable: true})
	}
	return s, nil
}

func excelCell(raw string, f dataset.Field) (any, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return nil, nil
	}
	u := strings.ToUpper(f.QualifiedType())
	if strings.Contains(u, "DECIMAL") || strings.Contains(u, "NUMERIC") {
		d, err := decimal.NewFromString(s)
		if err != nil {
			return nil, fmt.Errorf("不是合法的十进制数 %q", raw)
		}
		return d, nil
	}
	if strings.Contains(u, "INT") && !strings.Contains(u, "INTERVAL") && !strings.Contains(u, "POINT") {
		var n int64
		_, err := fmt.Sscan(s, &n)
		return n, err
	}
	if strings.Contains(u, "DATE") || strings.Contains(u, "TIME") {
		tm, err := parseFlexibleTime(s, strings.Contains(u, "TIME"))
		if err != nil {
			return nil, err
		}
		return tm, nil
	}
	return s, nil
}

func parseFlexibleTime(s string, timestamp bool) (time.Time, error) {
	layouts := []string{"2006-01-02"}
	if timestamp {
		layouts = []string{time.RFC3339, "2006-01-02 15:04:05", "2006-01-02T15:04:05", "2006-01-02"}
	}
	for _, l := range layouts {
		if tm, err := time.Parse(l, s); err == nil {
			return tm, nil
		}
	}
	return time.Time{}, fmt.Errorf("无法解析日期或时间 %q", s)
}
