package builtin

import (
	"fmt"

	"github.com/GlassETL/etl-engine/internal/node"
	"github.com/GlassETL/etl-engine/internal/nodes"
	"github.com/GlassETL/etl-engine/schemas"
)

// Register adds M1/M3 built-in node definitions to the registry.
// Execution factories are not registered in M1; this is metadata only.
func Register(reg *node.Registry) error {
	if reg == nil {
		return fmt.Errorf("节点注册表不能为空")
	}
	defs, err := Definitions()
	if err != nil {
		return err
	}
	for _, def := range defs {
		if err := reg.Register(def); err != nil {
			return err
		}
	}
	return nodes.RegisterFactories(reg)
}

// NewRegistry returns a registry with all built-in M1 definitions.
func NewRegistry() (*node.Registry, error) {
	reg := node.NewRegistry()
	if err := Register(reg); err != nil {
		return nil, err
	}
	return reg, nil
}

func loadSchema(name string) ([]byte, error) {
	b, err := schemas.FS.ReadFile("nodes/" + name)
	if err != nil {
		return nil, fmt.Errorf("读取节点 Schema %s 失败：%w", name, err)
	}
	return b, nil
}

// Definitions returns the built-in node contracts for this milestone.
func Definitions() ([]node.Definition, error) {
	csvSchema, err := loadSchema("source.csv.v1.json")
	if err != nil {
		return nil, err
	}
	parquetSrc, err := loadSchema("source.parquet.v1.json")
	if err != nil {
		return nil, err
	}
	selectSchema, err := loadSchema("transform.select.v1.json")
	if err != nil {
		return nil, err
	}
	filterSchema, err := loadSchema("transform.filter.v1.json")
	if err != nil {
		return nil, err
	}
	exprSchema, err := loadSchema("transform.expression.v1.json")
	if err != nil {
		return nil, err
	}
	joinSchema, err := loadSchema("transform.join.v1.json")
	if err != nil {
		return nil, err
	}
	aggSchema, err := loadSchema("transform.aggregate.v1.json")
	if err != nil {
		return nil, err
	}
	consoleSchema, err := loadSchema("sink.console.v1.json")
	if err != nil {
		return nil, err
	}
	parquetSink, err := loadSchema("sink.parquet.v1.json")
	if err != nil {
		return nil, err
	}
	chSink, err := loadSchema("sink.clickhouse.v1.json")
	if err != nil {
		return nil, err
	}

	in := func(name, title string, required, multiple bool) node.Port {
		return node.Port{Name: name, TitleZH: title, Required: required, Multiple: multiple}
	}
	out := func(name, title string) node.Port {
		return node.Port{Name: name, TitleZH: title, Required: false, Multiple: false}
	}

	defs := []node.Definition{
		{
			Type:          "source.csv",
			Version:       1,
			Category:      node.CategorySource,
			Title:         "CSV File",
			TitleZH:       "CSV 文件",
			Description:   "Read a delimited text file with optional explicit column types.",
			DescriptionZH: "读取 CSV 文件。建议为 SKU 等编码列指定字符串类型，避免前导零丢失。",
			Inputs:        nil,
			Outputs:       []node.Port{out("out", "输出")},
			ConfigSchema:  csvSchema,
			UIHints: node.UIHints{
				PaletteGroup:   "input",
				PaletteGroupZH: "输入",
				Controls: map[string]node.ControlHint{
					"path":      {Widget: "file-path", LabelZH: "文件路径", HelpZH: "相对工作流文件所在目录，或允许目录内的路径", Example: "data/orders.csv"},
					"header":    {Widget: "boolean", LabelZH: "首行是列名", Example: "true"},
					"delimiter": {Widget: "text", LabelZH: "分隔符", Example: ",", Advanced: true},
					"encoding":  {Widget: "enum", LabelZH: "文件编码", Example: "utf-8", Advanced: true},
					"columns":   {Widget: "column-types", LabelZH: "列类型", HelpZH: "为需要保留前导零或金额精度的列指定类型，例如 sku: VARCHAR、unit_price: DECIMAL(18,4)"},
				},
			},
		},
		{
			Type:          "source.parquet",
			Version:       1,
			Category:      node.CategorySource,
			Title:         "Parquet File",
			TitleZH:       "Parquet 文件",
			Description:   "Read a Parquet file as a source dataset.",
			DescriptionZH: "读取 Parquet 文件作为输入数据。",
			Outputs:       []node.Port{out("out", "输出")},
			ConfigSchema:  parquetSrc,
			UIHints: node.UIHints{
				PaletteGroup:   "input",
				PaletteGroupZH: "输入",
				Controls: map[string]node.ControlHint{
					"path": {Widget: "file-path", LabelZH: "文件路径", Example: "data/orders.parquet"},
				},
			},
		},
		{
			Type:          "transform.select",
			Version:       1,
			Category:      node.CategoryTransform,
			Title:         "Select Columns",
			TitleZH:       "选择列",
			Description:   "Keep, reorder, and optionally rename columns.",
			DescriptionZH: "勾选需要保留的列，可调整顺序或重命名，无需编写 SQL。",
			Inputs:        []node.Port{in("in", "输入", true, false)},
			Outputs:       []node.Port{out("out", "输出")},
			ConfigSchema:  selectSchema,
			UIHints: node.UIHints{
				PaletteGroup:   "column",
				PaletteGroupZH: "列操作",
				CustomEditor:   "select",
				Controls: map[string]node.ControlHint{
					"columns": {Widget: "field-multi-select", LabelZH: "保留的列", FieldSource: "input", HelpZH: "从输入字段中勾选，可填写别名"},
				},
			},
		},
		{
			Type:          "transform.filter",
			Version:       1,
			Category:      node.CategoryTransform,
			Title:         "Filter Rows",
			TitleZH:       "数据过滤",
			Description:   "Keep rows matching a structured AND/OR/NOT condition tree.",
			DescriptionZH: "用条件树过滤行，支持且/或/非以及比较运算，不必手写 SQL。",
			Inputs:        []node.Port{in("in", "输入", true, false)},
			Outputs:       []node.Port{out("out", "输出")},
			ConfigSchema:  filterSchema,
			UIHints: node.UIHints{
				PaletteGroup:   "row",
				PaletteGroupZH: "行操作",
				CustomEditor:   "filter",
				Controls: map[string]node.ControlHint{
					"condition": {Widget: "filter-builder", LabelZH: "过滤条件", FieldSource: "input", HelpZH: "选择字段、比较方式和值，可用且/或组合多条条件", Example: `{"field":"quantity","operator":"gt","value":0}`},
				},
			},
		},
		{
			Type:          "transform.expression",
			Version:       1,
			Category:      node.CategoryTransform,
			Title:         "Calculated Column",
			TitleZH:       "新增计算列",
			Description:   "Add columns using a small whitelist of operators and functions.",
			DescriptionZH: "通过点选字段和常用函数新增计算列。手写表达式属于高级选项。",
			Inputs:        []node.Port{in("in", "输入", true, false)},
			Outputs:       []node.Port{out("out", "输出")},
			ConfigSchema:  exprSchema,
			UIHints: node.UIHints{
				PaletteGroup:   "column",
				PaletteGroupZH: "列操作",
				CustomEditor:   "expression",
				Controls: map[string]node.ControlHint{
					"keep_input_columns": {Widget: "boolean", LabelZH: "保留原有列", Example: "true"},
					"expressions":        {Widget: "expression-builder", LabelZH: "计算列", FieldSource: "input", HelpZH: "为新列填写名称，并用字段与加减乘除、取整等函数组成表达式。空白代码框仅作为高级入口。"},
				},
			},
		},
		{
			Type:          "transform.join",
			Version:       1,
			Category:      node.CategoryTransform,
			Title:         "Join",
			TitleZH:       "左右合并",
			Description:   "Join two inputs on one or more key pairs.",
			DescriptionZH: "将左右两份数据按一个或多个字段配对合并，可处理字段重名。",
			Inputs:        []node.Port{in("left", "左表", true, false), in("right", "右表", true, false)},
			Outputs:       []node.Port{out("out", "输出")},
			ConfigSchema:  joinSchema,
			UIHints: node.UIHints{
				PaletteGroup:   "combine",
				PaletteGroupZH: "组合",
				CustomEditor:   "join",
				Controls: map[string]node.ControlHint{
					"join_type":            {Widget: "enum", LabelZH: "合并方式", HelpZH: "内连接只保留两边都匹配的行；左连接保留左表全部行", Example: "left"},
					"keys":                 {Widget: "join-keys", LabelZH: "连接键", HelpZH: "每行选择左表字段和对应的右表字段，支持复合键"},
					"conflict":             {Widget: "enum", LabelZH: "字段重名处理", Example: "suffix", Advanced: true},
					"validate_cardinality": {Widget: "boolean", LabelZH: "检查一对多关系", Advanced: true},
				},
			},
		},
		{
			Type:          "transform.aggregate",
			Version:       1,
			Category:      node.CategoryTransform,
			Title:         "Aggregate",
			TitleZH:       "分组汇总",
			Description:   "Group rows and compute sum, count, avg, min, or max.",
			DescriptionZH: "选择分组列和汇总指标，例如按 SKU 汇总销量。",
			Inputs:        []node.Port{in("in", "输入", true, false)},
			Outputs:       []node.Port{out("out", "输出")},
			ConfigSchema:  aggSchema,
			UIHints: node.UIHints{
				PaletteGroup:   "aggregate",
				PaletteGroupZH: "汇总",
				CustomEditor:   "aggregate",
				Controls: map[string]node.ControlHint{
					"group_by":     {Widget: "field-multi-select", LabelZH: "分组列", FieldSource: "input", HelpZH: "按这些字段分组，可留空表示对全部行汇总"},
					"aggregations": {Widget: "aggregation-list", LabelZH: "汇总指标", FieldSource: "input", HelpZH: "选择字段、函数（求和、计数、去重计数、平均、最小、最大）和新列名", Example: `[{"field":"quantity","function":"sum","alias":"sales"}]`},
				},
			},
		},
		{
			Type:          "sink.console",
			Version:       1,
			Category:      node.CategorySink,
			Title:         "Console",
			TitleZH:       "控制台输出",
			Description:   "Write a limited number of rows to standard output.",
			DescriptionZH: "将有限行数打印到控制台，适合调试，不会写入外部系统。",
			Inputs:        []node.Port{in("in", "输入", true, false)},
			ConfigSchema:  consoleSchema,
			UIHints: node.UIHints{
				PaletteGroup:   "output",
				PaletteGroupZH: "输出",
				Controls: map[string]node.ControlHint{
					"limit": {Widget: "number", LabelZH: "最多打印行数", Example: "100", HelpZH: "不超过 1000 行"},
				},
			},
		},
		{
			Type:          "sink.parquet",
			Version:       1,
			Category:      node.CategorySink,
			Title:         "Parquet File",
			TitleZH:       "Parquet 输出",
			Description:   "Write the result to a Parquet file.",
			DescriptionZH: "将结果写入 Parquet 文件，默认使用 ZSTD 压缩。",
			Inputs:        []node.Port{in("in", "输入", true, false)},
			ConfigSchema:  parquetSink,
			UIHints: node.UIHints{
				PaletteGroup:   "output",
				PaletteGroupZH: "输出",
				Controls: map[string]node.ControlHint{
					"path":        {Widget: "file-path", LabelZH: "输出路径", Example: "output/sales.parquet"},
					"compression": {Widget: "enum", LabelZH: "压缩方式", Example: "zstd"},
				},
			},
		},

		{
			Type:          "sink.clickhouse",
			Version:       1,
			Category:      node.CategorySink,
			Title:         "ClickHouse",
			TitleZH:       "ClickHouse 输出",
			Description:   "Append rows to a pre-created ClickHouse table using bounded official batches.",
			DescriptionZH: "可选的分析库输出路径之一。将结果以有界批次写入预先创建的 ClickHouse 表。默认追加；可选按运行编号幂等重写。写入失败或确认不确定时不会自动重试。ClickHouse 不是默认或唯一落库方式。",
			Inputs:        []node.Port{in("in", "输入", true, false)},
			ConfigSchema:  chSink,
			UIHints: node.UIHints{
				PaletteGroup:   "output",
				PaletteGroupZH: "输出",
				CustomEditor:   "clickhouse-sink",
				Controls: map[string]node.ControlHint{
					"connection":            {Widget: "connection-select", LabelZH: "数据连接", HelpZH: "选择已配置的 ClickHouse 连接，工作流只引用连接 ID"},
					"database":              {Widget: "text", LabelZH: "数据库", Example: "dwd"},
					"table":                 {Widget: "text", LabelZH: "目标表", HelpZH: "目标表需预先创建，当前仅支持追加写入", Example: "sku_sales"},
					"columns":               {Widget: "column-mapping", LabelZH: "字段映射", FieldSource: "input", HelpZH: "将输入字段映射到目标列。金额请使用 DECIMAL，禁止用浮点计算"},
					"include_run_id_column": {Widget: "text", LabelZH: "写入运行编号的列", Example: "run_id", Advanced: true},
					"write_mode":            {Widget: "enum", LabelZH: "写入方式", Example: "append", HelpZH: "append 为追加。idempotent 按运行编号先删后写，只保证本表本运行幂等，不是跨输出的 exactly-once。", Advanced: true},
					"batch_rows":            {Widget: "number", LabelZH: "每批最大行数", Example: "10000", Advanced: true},
					"batch_bytes":           {Widget: "number", LabelZH: "每批估算字节上限", Example: "16777216", Advanced: true},
				},
			},
		},
	}

	m5, err := m5Definitions()
	if err != nil {
		return nil, err
	}
	return append(defs, m5...), nil
}
