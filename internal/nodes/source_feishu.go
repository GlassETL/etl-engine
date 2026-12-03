package nodes

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/shopspring/decimal"

	"github.com/GlassETL/etl-engine/internal/connection"
	"github.com/GlassETL/etl-engine/internal/dataset"
	"github.com/GlassETL/etl-engine/internal/node"
)

type feishuBitableSource struct{ spec node.NodeSpec }
type feishuSheetSource struct{ spec node.NodeSpec }

func newFeishuBitableSource(spec node.NodeSpec, _ *node.Definition) (node.Operator, error) {
	return &feishuBitableSource{spec: spec}, nil
}
func newFeishuSheetSource(spec node.NodeSpec, _ *node.Definition) (node.Operator, error) {
	return &feishuSheetSource{spec: spec}, nil
}

func (o *feishuBitableSource) Category() string { return node.CategorySource }
func (o *feishuSheetSource) Category() string   { return node.CategorySource }

// FeishuClient talks to the Feishu Open API. Tests may inject a custom HTTP client and base URL.
type FeishuClient struct {
	BaseURL    string
	AppID      string
	AppSecret  string
	HTTPClient *http.Client
	token      string
}

func newFeishuClient(cfg connection.Resolved) *FeishuClient {
	hc := &http.Client{Timeout: 30 * time.Second}
	return &FeishuClient{BaseURL: cfg.BaseURL(), AppID: cfg.Config.AppID, AppSecret: cfg.AppSecret, HTTPClient: hc}
}

func (c *FeishuClient) doJSON(ctx context.Context, method, path string, body any, auth bool, dest any) error {
	var rdr io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return err
		}
		rdr = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.BaseURL+path, rdr)
	if err != nil {
		return err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if auth {
		token, err := c.tenantToken(ctx)
		if err != nil {
			return err
		}
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := c.HTTPClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		return err
	}
	if resp.StatusCode >= 300 {
		return fmt.Errorf("飞书接口返回 HTTP %d：%s", resp.StatusCode, truncate(string(raw), 300))
	}
	if dest == nil {
		return nil
	}
	if err := json.Unmarshal(raw, dest); err != nil {
		return fmt.Errorf("无法解析飞书响应：%w", err)
	}
	return nil
}

type feishuTokenResp struct {
	Code              int    `json:"code"`
	Msg               string `json:"msg"`
	TenantAccessToken string `json:"tenant_access_token"`
	Expire            int    `json:"expire"`
}

func (c *FeishuClient) tenantToken(ctx context.Context) (string, error) {
	if c.token != "" {
		return c.token, nil
	}
	var out feishuTokenResp
	if err := c.doJSON(ctx, http.MethodPost, "/open-apis/auth/v3/tenant_access_token/internal", map[string]string{
		"app_id": c.AppID, "app_secret": c.AppSecret,
	}, false, &out); err != nil {
		return "", err
	}
	if out.Code != 0 || out.TenantAccessToken == "" {
		return "", fmt.Errorf("获取飞书租户令牌失败：%s（code=%d）。请检查 app_id 与 app_secret_env", out.Msg, out.Code)
	}
	c.token = out.TenantAccessToken
	return c.token, nil
}

// PingFeishu fetches a tenant token to verify credentials.
func PingFeishu(ctx context.Context, cfg connection.Resolved) error {
	if cfg.AppSecret == "" {
		return fmt.Errorf("未从 %s 读到飞书应用密钥，无法测试连接", cfg.Config.AppSecretEnv)
	}
	_, err := newFeishuClient(cfg).tenantToken(ctx)
	return err
}

type bitableListResp struct {
	Code int    `json:"code"`
	Msg  string `json:"msg"`
	Data struct {
		HasMore   bool            `json:"has_more"`
		PageToken string          `json:"page_token"`
		Items     []bitableRecord `json:"items"`
	} `json:"data"`
}

type bitableRecord struct {
	RecordID string         `json:"record_id"`
	Fields   map[string]any `json:"fields"`
}

func (c *FeishuClient) listBitable(ctx context.Context, appToken, tableID string) ([]map[string]any, error) {
	var all []map[string]any
	page := ""
	for {
		q := url.Values{"page_size": []string{"500"}}
		if page != "" {
			q.Set("page_token", page)
		}
		path := fmt.Sprintf("/open-apis/bitable/v1/apps/%s/tables/%s/records?%s", url.PathEscape(appToken), url.PathEscape(tableID), q.Encode())
		var out bitableListResp
		if err := c.doJSON(ctx, http.MethodGet, path, nil, true, &out); err != nil {
			return nil, err
		}
		if out.Code != 0 {
			return nil, fmt.Errorf("读取飞书多维表格失败：%s（code=%d）", out.Msg, out.Code)
		}
		for _, it := range out.Data.Items {
			row := map[string]any{"record_id": it.RecordID}
			for k, v := range it.Fields {
				row[k] = flattenFeishuValue(v)
			}
			all = append(all, row)
		}
		if !out.Data.HasMore {
			break
		}
		page = out.Data.PageToken
		if page == "" {
			break
		}
	}
	return all, nil
}

type sheetValuesResp struct {
	Code int    `json:"code"`
	Msg  string `json:"msg"`
	Data struct {
		ValueRange struct {
			Values [][]any `json:"values"`
		} `json:"valueRange"`
	} `json:"data"`
}

func (c *FeishuClient) readSheet(ctx context.Context, spreadsheetToken, rng string) ([][]any, error) {
	path := fmt.Sprintf("/open-apis/sheets/v2/spreadsheets/%s/values/%s", url.PathEscape(spreadsheetToken), url.PathEscape(rng))
	var out sheetValuesResp
	if err := c.doJSON(ctx, http.MethodGet, path, nil, true, &out); err != nil {
		return nil, err
	}
	if out.Code != 0 {
		return nil, fmt.Errorf("读取飞书电子表格失败：%s（code=%d）", out.Msg, out.Code)
	}
	return out.Data.ValueRange.Values, nil
}

func (o *feishuBitableSource) Prepare(ctx context.Context, env *node.Env) (dataset.Outputs, error) {
	var cfg struct {
		Connection string `json:"connection"`
		AppToken   string `json:"app_token"`
		TableID    string `json:"table_id"`
		Columns    []struct {
			Name     string `json:"name"`
			Type     string `json:"type"`
			Nullable *bool  `json:"nullable"`
		} `json:"columns"`
	}
	if err := decodeConfig(o.spec.Config, &cfg); err != nil {
		return nil, err
	}
	if cfg.Connection == "" || cfg.AppToken == "" || cfg.TableID == "" {
		return nil, fmt.Errorf("请选择飞书连接，并填写多维表格 app_token 与数据表 ID")
	}
	connCfg, err := connection.Lookup(env.Connections, cfg.Connection, "feishu")
	if err != nil {
		return nil, err
	}
	if connCfg.AppSecret == "" {
		return nil, fmt.Errorf("未从环境变量 %s 读到飞书应用密钥", connCfg.Config.AppSecretEnv)
	}
	rows, err := newFeishuClient(connCfg).listBitable(ctx, cfg.AppToken, cfg.TableID)
	if err != nil {
		return nil, err
	}
	schema, data, err := mapsToTable(rows, cfg.Columns, []string{"record_id"})
	if err != nil {
		return nil, err
	}
	return loadRecords(ctx, env, o.spec.ID, "out", schema, data)
}

func (o *feishuSheetSource) Prepare(ctx context.Context, env *node.Env) (dataset.Outputs, error) {
	var cfg struct {
		Connection       string `json:"connection"`
		SpreadsheetToken string `json:"spreadsheet_token"`
		SheetID          string `json:"sheet_id"`
		Range            string `json:"range"`
		Header           *bool  `json:"header"`
		Columns          []struct {
			Name     string `json:"name"`
			Type     string `json:"type"`
			Nullable *bool  `json:"nullable"`
		} `json:"columns"`
	}
	if err := decodeConfig(o.spec.Config, &cfg); err != nil {
		return nil, err
	}
	if cfg.Connection == "" || cfg.SpreadsheetToken == "" {
		return nil, fmt.Errorf("请选择飞书连接并填写电子表格 spreadsheet_token")
	}
	header := true
	if cfg.Header != nil {
		header = *cfg.Header
	}
	rng := cfg.Range
	if rng == "" {
		if cfg.SheetID == "" {
			return nil, fmt.Errorf("请填写工作表范围，例如 Sheet1!A1:Z1000，或提供 sheet_id")
		}
		rng = cfg.SheetID
	}
	connCfg, err := connection.Lookup(env.Connections, cfg.Connection, "feishu")
	if err != nil {
		return nil, err
	}
	if connCfg.AppSecret == "" {
		return nil, fmt.Errorf("未从环境变量 %s 读到飞书应用密钥", connCfg.Config.AppSecretEnv)
	}
	values, err := newFeishuClient(connCfg).readSheet(ctx, cfg.SpreadsheetToken, rng)
	if err != nil {
		return nil, err
	}
	if len(values) == 0 {
		return nil, fmt.Errorf("飞书电子表格没有返回数据")
	}
	var names []string
	start := 0
	width := 0
	for _, r := range values {
		if len(r) > width {
			width = len(r)
		}
	}
	if header {
		for i := 0; i < width; i++ {
			name := fmt.Sprintf("col_%d", i+1)
			if i < len(values[0]) && values[0][i] != nil {
				if s := strings.TrimSpace(fmt.Sprint(values[0][i])); s != "" {
					name = s
				}
			}
			names = append(names, name)
		}
		start = 1
	} else {
		for i := 0; i < width; i++ {
			names = append(names, fmt.Sprintf("col_%d", i+1))
		}
	}
	schema, err := schemaFromExcel(names, cfg.Columns)
	if err != nil {
		return nil, err
	}
	var data [][]any
	for i := start; i < len(values); i++ {
		r := values[i]
		row := make([]any, len(schema.Fields))
		empty := true
		for j, fdef := range schema.Fields {
			var raw any
			if j < len(r) {
				raw = r[j]
			}
			if raw != nil && strings.TrimSpace(fmt.Sprint(raw)) != "" {
				empty = false
			}
			if raw == nil || strings.TrimSpace(fmt.Sprint(raw)) == "" {
				row[j] = nil
				continue
			}
			val, err := excelCell(fmt.Sprint(raw), fdef)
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

func flattenFeishuValue(v any) any {
	switch t := v.(type) {
	case nil:
		return nil
	case string, bool:
		return t
	case json.Number:
		if d, err := decimal.NewFromString(string(t)); err == nil {
			return d
		}
		return string(t)
	case float64:
		// encoding/json default; keep as decimal string to avoid binary float artifacts in VARCHAR,
		// but if it's a whole number use int
		return decimal.NewFromFloat(t).String()
	case []any, map[string]any:
		b, _ := json.Marshal(t)
		return string(b)
	default:
		return fmt.Sprint(t)
	}
}

func mapsToTable(rows []map[string]any, declared []struct {
	Name     string `json:"name"`
	Type     string `json:"type"`
	Nullable *bool  `json:"nullable"`
}, prefer []string) (dataset.Schema, [][]any, error) {
	var schema dataset.Schema
	var err error
	if len(declared) > 0 {
		schema, err = columnTypes(declared)
		if err != nil {
			return schema, nil, err
		}
	} else {
		seen := map[string]bool{}
		for _, k := range prefer {
			schema.Fields = append(schema.Fields, dataset.Field{Name: k, Type: "VARCHAR", Nullable: true})
			seen[k] = true
		}
		for _, row := range rows {
			for k := range row {
				if seen[k] {
					continue
				}
				seen[k] = true
				schema.Fields = append(schema.Fields, dataset.Field{Name: k, Type: "VARCHAR", Nullable: true})
			}
		}
		if len(schema.Fields) == 0 {
			schema.Fields = []dataset.Field{{Name: "record_id", Type: "VARCHAR", Nullable: true}}
		}
	}
	var data [][]any
	for _, row := range rows {
		rec := make([]any, len(schema.Fields))
		for i, f := range schema.Fields {
			rec[i] = row[f.Name]
		}
		data = append(data, rec)
	}
	return schema, data, nil
}

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n] + "..."
}
