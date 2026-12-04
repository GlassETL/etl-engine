package builtin

import "github.com/GlassETL/etl-engine/internal/node"

func m5Definitions() ([]node.Definition, error) {
	load := func(name string) ([]byte, error) { return loadSchema(name) }
	in := func(name, title string, required, multiple bool) node.Port {
		return node.Port{Name: name, TitleZH: title, Required: required, Multiple: multiple}
	}
	out := func(name, title string) node.Port {
		return node.Port{Name: name, TitleZH: title, Required: false, Multiple: false}
	}
	must := map[string][]byte{}
	for _, n := range []string{
		"source.json.v1.json", "source.excel.v1.json", "source.mysql.v1.json",
		"source.mongodb.v1.json", "source.feishu_bitable.v1.json", "source.feishu_sheet.v1.json",
		"transform.rename.v1.json", "transform.cast.v1.json", "transform.union.v1.json",
		"transform.distinct.v1.json", "transform.sort.v1.json", "transform.limit.v1.json",
		"transform.sql.v1.json", "transform.allocation.v1.json", "sink.csv.v1.json",
		"source.s3.v1.json", "sink.s3.v1.json",
	} {
		b, err := load(n)
		if err != nil {
			return nil, err
		}
		must[n] = b
	}

	colHint := node.ControlHint{Widget: "column-types", LabelZH: "列类型", HelpZH: "为 SKU 等编码指定字符串、为金额指定 DECIMAL，避免前导零或精度丢失"}
	return []node.Definition{
		{
			Type: "source.json", Version: 1, Category: node.CategorySource,
			Title: "JSON File", TitleZH: "JSON 文件",
			Description:   "Read a JSON or newline-delimited JSON file.",
			DescriptionZH: "读取 JSON 或换行分隔的 JSON 文件。建议为编码和金额指定列类型。",
			Outputs:       []node.Port{out("out", "输出")}, ConfigSchema: must["source.json.v1.json"],
			UIHints: node.UIHints{PaletteGroup: "input", PaletteGroupZH: "输入", Controls: map[string]node.ControlHint{
				"path":    {Widget: "file-path", LabelZH: "文件路径", Example: "data/orders.json"},
				"format":  {Widget: "enum", LabelZH: "格式", Example: "auto", Advanced: true},
				"columns": colHint,
			}},
		},
		{
			Type: "source.excel", Version: 1, Category: node.CategorySource,
			Title: "Excel File", TitleZH: "Excel 文件",
			Description:   "Read an .xlsx worksheet.",
			DescriptionZH: "读取 Excel 工作表。可选择工作表名称，并为金额、SKU 指定类型。",
			Outputs:       []node.Port{out("out", "输出")}, ConfigSchema: must["source.excel.v1.json"],
			UIHints: node.UIHints{PaletteGroup: "input", PaletteGroupZH: "输入", Controls: map[string]node.ControlHint{
				"path":    {Widget: "file-path", LabelZH: "文件路径", Example: "data/orders.xlsx"},
				"sheet":   {Widget: "text", LabelZH: "工作表", HelpZH: "留空表示使用第一个工作表", Example: "Sheet1"},
				"header":  {Widget: "boolean", LabelZH: "首行是列名", Example: "true"},
				"columns": colHint,
			}},
		},
		{
			Type: "source.mysql", Version: 1, Category: node.CategorySource,
			Title: "MySQL Table", TitleZH: "MySQL 表",
			Description:   "Read a table from a MySQL connection.",
			DescriptionZH: "从已配置的 MySQL 连接读取数据表。默认选择库和表；自定义 SQL 仅作为可折叠的高级入口。",
			Outputs:       []node.Port{out("out", "输出")}, ConfigSchema: must["source.mysql.v1.json"],
			UIHints: node.UIHints{PaletteGroup: "input", PaletteGroupZH: "输入", CustomEditor: "mysql-source", Controls: map[string]node.ControlHint{
				"connection": {Widget: "connection-select", LabelZH: "数据连接", HelpZH: "选择类型为 MySQL 的连接"},
				"database":   {Widget: "text", LabelZH: "数据库", Example: "etl"},
				"table":      {Widget: "text", LabelZH: "数据表", Example: "orders"},
				"query":      {Widget: "sql-editor", LabelZH: "只读 SQL（高级）", HelpZH: "仅技术人员使用。必须是单条 SELECT，主路径请直接选表。", Advanced: true},
				"columns":    colHint,
			}},
		},
		{
			Type: "source.mongodb", Version: 1, Category: node.CategorySource,
			Title: "MongoDB Collection", TitleZH: "MongoDB 集合",
			Description:   "Read documents from a MongoDB collection and flatten first-level fields.",
			DescriptionZH: "从 MongoDB 集合读取文档，并展开为表格（嵌套字段会变成 JSON 文本）。筛选条件是高级选项。",
			Outputs:       []node.Port{out("out", "输出")}, ConfigSchema: must["source.mongodb.v1.json"],
			UIHints: node.UIHints{PaletteGroup: "input", PaletteGroupZH: "输入", Controls: map[string]node.ControlHint{
				"connection": {Widget: "connection-select", LabelZH: "数据连接"},
				"database":   {Widget: "text", LabelZH: "数据库", Example: "etl"},
				"collection": {Widget: "text", LabelZH: "集合", Example: "orders"},
				"filter":     {Widget: "json-editor", LabelZH: "筛选条件（高级）", HelpZH: "可选，JSON 查询。主路径可不填，读取全部文档。", Advanced: true},
				"limit":      {Widget: "number", LabelZH: "最多读取条数", Example: "10000"},
				"columns":    colHint,
			}},
		},
		{
			Type: "source.feishu_bitable", Version: 1, Category: node.CategorySource,
			Title: "Feishu Bitable", TitleZH: "飞书多维表格",
			Description:   "Read records from a Feishu/Lark Bitable table.",
			DescriptionZH: "读取飞书多维表格中的记录。请先配置飞书应用连接，再填写表格 app_token 和数据表 ID。",
			Outputs:       []node.Port{out("out", "输出")}, ConfigSchema: must["source.feishu_bitable.v1.json"],
			UIHints: node.UIHints{PaletteGroup: "input", PaletteGroupZH: "输入", Controls: map[string]node.ControlHint{
				"connection": {Widget: "connection-select", LabelZH: "飞书连接"},
				"app_token":  {Widget: "text", LabelZH: "多维表格 app_token", Example: "bascnXXXXXXXX"},
				"table_id":   {Widget: "text", LabelZH: "数据表 ID", Example: "tblXXXX"},
				"columns":    colHint,
			}},
		},
		{
			Type: "source.feishu_sheet", Version: 1, Category: node.CategorySource,
			Title: "Feishu Spreadsheet", TitleZH: "飞书电子表格",
			Description:   "Read a range from a Feishu/Lark spreadsheet.",
			DescriptionZH: "读取飞书电子表格中的单元格范围。默认首行作为列名。",
			Outputs:       []node.Port{out("out", "输出")}, ConfigSchema: must["source.feishu_sheet.v1.json"],
			UIHints: node.UIHints{PaletteGroup: "input", PaletteGroupZH: "输入", Controls: map[string]node.ControlHint{
				"connection":        {Widget: "connection-select", LabelZH: "飞书连接"},
				"spreadsheet_token": {Widget: "text", LabelZH: "电子表格 token"},
				"sheet_id":          {Widget: "text", LabelZH: "工作表 ID", Advanced: true},
				"range":             {Widget: "text", LabelZH: "单元格范围", Example: "Sheet1!A1:Z1000"},
				"header":            {Widget: "boolean", LabelZH: "首行是列名", Example: "true"},
				"columns":           colHint,
			}},
		},
		{
			Type: "transform.rename", Version: 1, Category: node.CategoryTransform,
			Title: "Rename Columns", TitleZH: "重命名列",
			Description:   "Rename selected columns and keep the rest.",
			DescriptionZH: "将选中的字段改成新名称，其余字段保持不变。",
			Inputs:        []node.Port{in("in", "输入", true, false)}, Outputs: []node.Port{out("out", "输出")},
			ConfigSchema: must["transform.rename.v1.json"],
			UIHints: node.UIHints{PaletteGroup: "column", PaletteGroupZH: "列操作", Controls: map[string]node.ControlHint{
				"mappings": {Widget: "rename-list", LabelZH: "字段重命名", FieldSource: "input", HelpZH: "选择原字段并填写新名称"},
			}},
		},
		{
			Type: "transform.cast", Version: 1, Category: node.CategoryTransform,
			Title: "Cast Types", TitleZH: "转换类型",
			Description:   "Cast selected columns to explicit types.",
			DescriptionZH: "将选中字段转换为指定类型，例如把金额转为 DECIMAL(18,4)，把 SKU 转为文本。",
			Inputs:        []node.Port{in("in", "输入", true, false)}, Outputs: []node.Port{out("out", "输出")},
			ConfigSchema: must["transform.cast.v1.json"],
			UIHints: node.UIHints{PaletteGroup: "column", PaletteGroupZH: "列操作", Controls: map[string]node.ControlHint{
				"columns": {Widget: "cast-list", LabelZH: "类型转换", FieldSource: "input", Example: `[{"name":"sku","type":"VARCHAR"}]`},
			}},
		},
		{
			Type: "transform.union", Version: 1, Category: node.CategoryTransform,
			Title: "Union", TitleZH: "合并行",
			Description:   "Union two or more inputs.",
			DescriptionZH: "将多路输入的行合并在一起。默认按字段名对齐（BY NAME），并保留重复行。",
			Inputs:        []node.Port{in("in", "输入", true, true)}, Outputs: []node.Port{out("out", "输出")},
			ConfigSchema: must["transform.union.v1.json"],
			UIHints: node.UIHints{PaletteGroup: "combine", PaletteGroupZH: "组合", Controls: map[string]node.ControlHint{
				"by_name": {Widget: "boolean", LabelZH: "按字段名对齐", Example: "true"},
				"all":     {Widget: "boolean", LabelZH: "保留重复行", Example: "true"},
			}},
		},
		{
			Type: "transform.distinct", Version: 1, Category: node.CategoryTransform,
			Title: "Distinct", TitleZH: "去重",
			Description:   "Drop duplicate rows.",
			DescriptionZH: "去掉重复行。可选择按部分字段去重；留空表示整行去重。",
			Inputs:        []node.Port{in("in", "输入", true, false)}, Outputs: []node.Port{out("out", "输出")},
			ConfigSchema: must["transform.distinct.v1.json"],
			UIHints: node.UIHints{PaletteGroup: "row", PaletteGroupZH: "行操作", Controls: map[string]node.ControlHint{
				"columns": {Widget: "field-multi-select", LabelZH: "按这些字段去重", FieldSource: "input", HelpZH: "留空表示整行比较"},
			}},
		},
		{
			Type: "transform.sort", Version: 1, Category: node.CategoryTransform,
			Title: "Sort", TitleZH: "排序",
			Description:   "Sort rows by selected fields.",
			DescriptionZH: "按选择的字段升序或降序排列。",
			Inputs:        []node.Port{in("in", "输入", true, false)}, Outputs: []node.Port{out("out", "输出")},
			ConfigSchema: must["transform.sort.v1.json"],
			UIHints: node.UIHints{PaletteGroup: "row", PaletteGroupZH: "行操作", Controls: map[string]node.ControlHint{
				"keys": {Widget: "sort-keys", LabelZH: "排序规则", FieldSource: "input"},
			}},
		},
		{
			Type: "transform.limit", Version: 1, Category: node.CategoryTransform,
			Title: "Limit", TitleZH: "限制行数",
			Description:   "Keep a limited number of rows.",
			DescriptionZH: "只保留前面若干行，可选跳过开头的行。",
			Inputs:        []node.Port{in("in", "输入", true, false)}, Outputs: []node.Port{out("out", "输出")},
			ConfigSchema: must["transform.limit.v1.json"],
			UIHints: node.UIHints{PaletteGroup: "row", PaletteGroupZH: "行操作", Controls: map[string]node.ControlHint{
				"limit":  {Widget: "number", LabelZH: "最多保留行数", Example: "100"},
				"offset": {Widget: "number", LabelZH: "跳过开头行数", Example: "0"},
			}},
		},
		{
			Type: "transform.sql", Version: 1, Category: node.CategoryTransform,
			Title: "SQL Query", TitleZH: "SQL 查询（高级）",
			Description:   "Advanced single SELECT against the input, referenced as input.",
			DescriptionZH: "高级入口：对上游数据编写单条只读 SQL，请使用 input 作为表名。业务人员请优先使用过滤、汇总等可视化节点。",
			Inputs:        []node.Port{in("in", "输入", true, false)}, Outputs: []node.Port{out("out", "输出")},
			ConfigSchema: must["transform.sql.v1.json"],
			UIHints: node.UIHints{PaletteGroup: "advanced", PaletteGroupZH: "高级", CustomEditor: "sql-editor", Controls: map[string]node.ControlHint{
				"sql": {Widget: "sql-editor", LabelZH: "只读 SQL", HelpZH: "必须是单条 SELECT 或 WITH，并用 input 引用上游。禁止写入类语句。", Example: "SELECT sku, SUM(quantity) AS qty FROM input GROUP BY sku", Advanced: true, FieldSource: "input"},
			}},
		},
		{
			Type: "transform.allocation", Version: 1, Category: node.CategoryTransform,
			Title: "Allocation", TitleZH: "财务分摊",
			Description:   "Allocate amounts to targets using integer largest-remainder math.",
			DescriptionZH: "将费用按平均或权重分摊到目标。使用整数最小货币单位和最大余数补偿，保证原始金额=已分摊+未分摊。异常行进入 rejected 端口。",
			Inputs:        []node.Port{in("amounts", "费用", true, false), in("weights", "权重或目标", true, false)},
			Outputs:       []node.Port{out("out", "分摊明细"), out("summary", "守恒汇总"), out("rejected", "拒绝行")},
			ConfigSchema:  must["transform.allocation.v1.json"],
			UIHints: node.UIHints{PaletteGroup: "allocate", PaletteGroupZH: "分摊", CustomEditor: "allocation", Controls: map[string]node.ControlHint{
				"source_id_field":      {Widget: "field-select", LabelZH: "费用编号字段", FieldSource: "amounts", Example: "fee_id"},
				"amount_field":         {Widget: "field-select", LabelZH: "金额字段", FieldSource: "amounts", HelpZH: "请使用 DECIMAL，不要用浮点列", Example: "amount"},
				"target_keys":          {Widget: "field-multi-select", LabelZH: "目标键字段", FieldSource: "weights", Example: "dept"},
				"join_keys":            {Widget: "field-multi-select", LabelZH: "匹配键（如币种）", FieldSource: "amounts", HelpZH: "费用与目标必须在这些字段上一致，例如 currency"},
				"method":               {Widget: "enum", LabelZH: "分摊方法", Example: "weighted", HelpZH: "平均或加权"},
				"weight_field":         {Widget: "field-select", LabelZH: "权重字段", FieldSource: "weights", HelpZH: "加权分摊时必填"},
				"precision":            {Widget: "number", LabelZH: "金额小数位", Example: "2", HelpZH: "按最小货币单位计算，超出小数位的金额会被拒绝"},
				"remainder_strategy":   {Widget: "enum", LabelZH: "余数处理", Example: "largest_remainder", HelpZH: "当前仅支持最大余数补偿"},
				"zero_weight_strategy": {Widget: "enum", LabelZH: "总权重为零时", Example: "reject"},
				"unmatched_strategy":   {Widget: "enum", LabelZH: "找不到目标时", Example: "reject"},
			}},
		},
		{
			Type: "sink.csv", Version: 1, Category: node.CategorySink,
			Title: "CSV File", TitleZH: "CSV 输出",
			Description:   "Write the result to a CSV file.",
			DescriptionZH: "将结果写入 CSV 文件。路径相对于工作流文件目录。",
			Inputs:        []node.Port{in("in", "输入", true, false)}, ConfigSchema: must["sink.csv.v1.json"],
			UIHints: node.UIHints{PaletteGroup: "output", PaletteGroupZH: "输出", Controls: map[string]node.ControlHint{
				"path":      {Widget: "file-path", LabelZH: "输出路径", Example: "output/sales.csv"},
				"header":    {Widget: "boolean", LabelZH: "写入列名", Example: "true"},
				"delimiter": {Widget: "text", LabelZH: "分隔符", Example: ",", Advanced: true},
			}},
		},
		{
			Type: "source.s3", Version: 1, Category: node.CategorySource,
			Title: "Object Storage", TitleZH: "对象存储输入",
			Description:   "Read a Parquet, CSV or JSON object from an S3-compatible store such as RustFS.",
			DescriptionZH: "从 S3 兼容对象存储（如 RustFS）读取 Parquet、CSV 或 JSON。对象键可使用 {run_id}。",
			Outputs:       []node.Port{out("out", "输出")}, ConfigSchema: must["source.s3.v1.json"],
			UIHints: node.UIHints{PaletteGroup: "input", PaletteGroupZH: "输入", Controls: map[string]node.ControlHint{
				"connection": {Widget: "connection-select", LabelZH: "对象存储连接", HelpZH: "选择 S3 或 RustFS 连接，工作流只引用连接 ID"},
				"bucket":     {Widget: "text", LabelZH: "桶名称", HelpZH: "可留空以使用连接中的默认桶"},
				"key":        {Widget: "text", LabelZH: "对象键", Example: "runs/2026/sales.parquet"},
				"format":     {Widget: "enum", LabelZH: "格式", Example: "parquet", HelpZH: "可按对象键后缀推断"},
			}},
		},
		{
			Type: "sink.s3", Version: 1, Category: node.CategorySink,
			Title: "Object Storage", TitleZH: "对象存储输出",
			Description:   "Write Parquet or CSV to an S3-compatible store using a staging object then publish.",
			DescriptionZH: "将结果以 Parquet 或 CSV 写入 S3 兼容对象存储。先上传暂存对象，成功后再发布到目标键。这是与本地文件、数据集发布、ClickHouse 并列的持久化路径。",
			Inputs:        []node.Port{in("in", "输入", true, false)}, ConfigSchema: must["sink.s3.v1.json"],
			UIHints: node.UIHints{PaletteGroup: "output", PaletteGroupZH: "输出", Controls: map[string]node.ControlHint{
				"connection":  {Widget: "connection-select", LabelZH: "对象存储连接"},
				"bucket":      {Widget: "text", LabelZH: "桶名称"},
				"key":         {Widget: "text", LabelZH: "对象键", Example: "runs/{run_id}/sales.parquet", HelpZH: "可用 {run_id}、{node_id} 生成不可变路径"},
				"format":      {Widget: "enum", LabelZH: "格式", Example: "parquet"},
				"compression": {Widget: "enum", LabelZH: "Parquet 压缩", Example: "zstd", Advanced: true},
			}},
		},
	}, nil
}
