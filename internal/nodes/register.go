package nodes

import "github.com/GlassETL/etl-engine/internal/node"

// RegisterFactories attaches official M3 execution factories to a registry
// that already contains the corresponding definitions.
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
	} {
		if err := reg.RegisterFactory(it.typ, it.ver, it.fn); err != nil {
			return err
		}
	}
	return nil
}
