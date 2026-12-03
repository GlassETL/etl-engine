package main

import (
	"encoding/json"
	"os"
	"time"
)

// Report is the machine-readable M0 PoC result. Unknown metrics are null.
type Report struct {
	Milestone        string         `json:"milestone"`
	GeneratedAt      string         `json:"generated_at"`
	Timezone         string         `json:"timezone"`
	GoVersion        string         `json:"go_version"`
	GOOS             string         `json:"goos"`
	GOARCH           string         `json:"goarch"`
	DuckDBGo         string         `json:"duckdb_go"`
	ClickHouseGo     string         `json:"clickhouse_go"`
	ClickHouseServer *string        `json:"clickhouse_server"`
	WorkDir          string         `json:"work_dir"`
	RSSAtStart       *uint64        `json:"rss_at_start_bytes"`
	RSSAtEnd         *uint64        `json:"rss_at_end_bytes"`
	TempDirBytes     *uint64        `json:"temp_dir_bytes"`
	TotalDurationMS  int64          `json:"total_duration_ms"`
	Parquet          *PathResult    `json:"parquet"`
	ClickHouse       *CHResult      `json:"clickhouse"`
	Checks           []CheckResult  `json:"checks"`
	TwoNode          *TwoNodeResult `json:"two_node"`
	Unverified       []string       `json:"unverified"`
	Failed           []string       `json:"failed"`
}

type PathResult struct {
	Passed     bool       `json:"passed"`
	Path       string     `json:"path"`
	Rows       int        `json:"rows"`
	DurationMS int64      `json:"duration_ms"`
	FileBytes  *uint64    `json:"file_bytes"`
	Error      string     `json:"error,omitempty"`
	Sample     []SalesDTO `json:"sample,omitempty"`
}

type SalesDTO struct {
	SKU    string `json:"sku"`
	Qty    int64  `json:"qty"`
	Amount string `json:"amount"`
}

type CHResult struct {
	Attempted     bool                   `json:"attempted"`
	Passed        bool                   `json:"passed"`
	Addr          string                 `json:"addr"`
	Database      string                 `json:"database"`
	Table         string                 `json:"table"`
	SkipReason    string                 `json:"skip_reason,omitempty"`
	Error         string                 `json:"error,omitempty"`
	Write         *ClickHouseWriteResult `json:"write,omitempty"`
	RoundtripRows int                    `json:"roundtrip_rows,omitempty"`
	ServerVersion string                 `json:"server_version,omitempty"`
	DurationMS    int64                  `json:"duration_ms"`
}

func salesDTO(rows []SalesRow) []SalesDTO {
	out := make([]SalesDTO, 0, len(rows))
	for _, r := range rows {
		out = append(out, SalesDTO{SKU: r.SKU, Qty: r.Qty, Amount: r.Amount.StringFixed(4)})
	}
	return out
}

func fileSize(path string) *uint64 {
	info, err := os.Stat(path)
	if err != nil {
		return nil
	}
	v := uint64(info.Size())
	return &v
}

func nowShanghai() string {
	loc, err := time.LoadLocation("Asia/Shanghai")
	if err != nil {
		return time.Now().Format(time.RFC3339)
	}
	return time.Now().In(loc).Format(time.RFC3339)
}

func writeJSON(path string, v any) error {
	data, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return err
	}
	data = append(data, '\n')
	return os.WriteFile(path, data, 0o644)
}
