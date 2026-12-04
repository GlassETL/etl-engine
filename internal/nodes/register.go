package nodes

import "github.com/GlassETL/etl-engine/internal/node"

// RegisterFactories attaches official M3 execution factories to a registry
// that already contains the corresponding definitions. Includes M5 official and user-required default sources.
func RegisterFactories(reg *node.Registry) error {
	type item struct {
		typ string
		ver int
		fn  node.Factory
	}
	for _, it := range []item{
		{"source.csv", 1, newCSVSource},
		{"source.parquet", 1, newParquetSource},
		{"transform.select", 1, newSelect},
		{"transform.filter", 1, newFilter},
		{"transform.expression", 1, newExpression},
		{"transform.join", 1, newJoin},
		{"transform.aggregate", 1, newAggregate},
		{"sink.console", 1, newConsoleSink},
		{"sink.parquet", 1, newParquetSink},
		{"sink.clickhouse", 1, newClickHouseSink},
		{"source.json", 1, newJSONSource},
		{"source.excel", 1, newExcelSource},
		{"source.mysql", 1, newMySQLSource},
		{"source.mongodb", 1, newMongoSource},
		{"source.feishu_bitable", 1, newFeishuBitableSource},
		{"source.feishu_sheet", 1, newFeishuSheetSource},
		{"transform.rename", 1, newRename},
		{"transform.cast", 1, newCast},
		{"transform.union", 1, newUnion},
		{"transform.distinct", 1, newDistinct},
		{"transform.sort", 1, newSort},
		{"transform.limit", 1, newLimit},
		{"transform.sql", 1, newSQL},
		{"transform.allocation", 1, newAllocation},
		{"sink.csv", 1, newCSVSink},
		{"source.s3", 1, newS3Source},
		{"sink.s3", 1, newS3Sink},
	} {
		if err := reg.RegisterFactory(it.typ, it.ver, it.fn); err != nil {
			return err
		}
	}
	return nil
}
