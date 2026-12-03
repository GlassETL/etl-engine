package nodes

import (
	"context"
	"fmt"

	"github.com/shopspring/decimal"

	"github.com/GlassETL/etl-engine/internal/dataset"
	eng "github.com/GlassETL/etl-engine/internal/engine/duckdb"
	"github.com/GlassETL/etl-engine/internal/node"
)

type allocationOp struct{ spec node.NodeSpec }

func newAllocation(spec node.NodeSpec, _ *node.Definition) (node.Operator, error) {
	return &allocationOp{spec: spec}, nil
}

func (o *allocationOp) Category() string { return node.CategoryTransform }

func (o *allocationOp) Materialize(ctx context.Context, env *node.Env, inputs dataset.Inputs) (dataset.Outputs, error) {
	var cfg AllocationConfig
	if err := decodeConfig(o.spec.Config, &cfg); err != nil {
		return nil, err
	}
	if err := normalizeAllocConfig(&cfg); err != nil {
		return nil, err
	}
	amtDS, ok := inputs.First("amounts")
	if !ok {
		return nil, fmt.Errorf("请连接费用（amounts）输入")
	}
	wtDS, ok := inputs.First("weights")
	if !ok {
		return nil, fmt.Errorf("请连接权重或目标（weights）输入")
	}
	amtRows, _, err := queryRowMaps(ctx, env, o.spec.ID, amtDS.Reference.Name)
	if err != nil {
		return nil, err
	}
	wtRows, _, err := queryRowMaps(ctx, env, o.spec.ID, wtDS.Reference.Name)
	if err != nil {
		return nil, err
	}

	var amounts []AllocAmount
	var rejected []AllocRejected
	var summary []AllocSummary
	for _, row := range amtRows {
		src, ok := cellString(row[cfg.SourceIDField])
		if !ok {
			rejected = append(rejected, AllocRejected{Code: codeNullValue, Reason: "费用编号为空或缺失"})
			continue
		}
		amt, present, err := cellDecimal(row[cfg.AmountField])
		if !present {
			rejected = append(rejected, AllocRejected{SourceID: src, Code: codeNullValue, Reason: "金额为空", Join: projectStrings(row, cfg.JoinKeys)})
			summary = append(summary, AllocSummary{SourceID: src, Join: projectStrings(row, cfg.JoinKeys), Status: allocRejected, RejectedCode: codeNullValue})
			continue
		}
		if err != nil {
			rejected = append(rejected, AllocRejected{SourceID: src, Original: amt, Code: codeAmountScale, Reason: "金额无法解析为十进制数", Join: projectStrings(row, cfg.JoinKeys)})
			summary = append(summary, AllocSummary{SourceID: src, Join: projectStrings(row, cfg.JoinKeys), Original: amt, Unallocated: amt, Status: allocRejected, RejectedCode: codeAmountScale})
			continue
		}
		amounts = append(amounts, AllocAmount{SourceID: src, Amount: amt, Join: projectStrings(row, cfg.JoinKeys), Raw: row})
	}
	var weights []AllocWeight
	for _, row := range wtRows {
		w := AllocWeight{Target: projectStrings(row, cfg.TargetKeys), Join: projectStrings(row, cfg.JoinKeys), Raw: row}
		if cfg.Method == "weighted" {
			dw, present, err := cellDecimal(row[cfg.WeightField])
			if !present || err != nil {
				// invalid weight rows cause the matching amount to be rejected later if needed;
				// record as a zero-weight placeholder only when present=false? treat as reject-at-source by skipping and leaving unmatched or attach NaN.
				if !present {
					w.Weight = decimal.Zero
				} else {
					return nil, fmt.Errorf("权重字段 %s 无法解析为十进制数：%v", cfg.WeightField, err)
				}
			} else {
				w.Weight = dw
			}
		}
		weights = append(weights, w)
	}

	out, sums, rej, err := Allocate(cfg, amounts, weights)
	if err != nil {
		return nil, err
	}
	rejected = append(rejected, rej...)
	summary = append(summary, sums...)

	prec := cfg.Precision
	amtType := fmt.Sprintf("DECIMAL(38,%d)", prec)
	outSchema := dataset.Schema{Fields: []dataset.Field{
		{Name: "source_id", Type: "VARCHAR"},
	}}
	for _, k := range cfg.JoinKeys {
		outSchema.Fields = append(outSchema.Fields, dataset.Field{Name: "join_" + k, Type: "VARCHAR"})
	}
	for _, k := range cfg.TargetKeys {
		outSchema.Fields = append(outSchema.Fields, dataset.Field{Name: "target_" + k, Type: "VARCHAR"})
	}
	outSchema.Fields = append(outSchema.Fields, dataset.Field{Name: "allocated_amount", Type: amtType, Precision: 38, Scale: prec})

	sumSchema := dataset.Schema{Fields: []dataset.Field{{Name: "source_id", Type: "VARCHAR"}}}
	for _, k := range cfg.JoinKeys {
		sumSchema.Fields = append(sumSchema.Fields, dataset.Field{Name: "join_" + k, Type: "VARCHAR"})
	}
	sumSchema.Fields = append(sumSchema.Fields,
		dataset.Field{Name: "original_amount", Type: amtType, Precision: 38, Scale: prec},
		dataset.Field{Name: "allocated_amount", Type: amtType, Precision: 38, Scale: prec},
		dataset.Field{Name: "unallocated_amount", Type: amtType, Precision: 38, Scale: prec},
		dataset.Field{Name: "status", Type: "VARCHAR"},
		dataset.Field{Name: "rejected_code", Type: "VARCHAR", Nullable: true},
	)

	rejSchema := dataset.Schema{Fields: []dataset.Field{{Name: "source_id", Type: "VARCHAR", Nullable: true}}}
	for _, k := range cfg.JoinKeys {
		rejSchema.Fields = append(rejSchema.Fields, dataset.Field{Name: "join_" + k, Type: "VARCHAR", Nullable: true})
	}
	rejSchema.Fields = append(rejSchema.Fields,
		dataset.Field{Name: "original_amount", Type: amtType, Precision: 38, Scale: prec, Nullable: true},
		dataset.Field{Name: "reason_code", Type: "VARCHAR"},
		dataset.Field{Name: "reason", Type: "VARCHAR"},
	)

	outRows := make([][]any, 0, len(out))
	for _, r := range out {
		row := []any{r.SourceID}
		for _, k := range cfg.JoinKeys {
			row = append(row, r.Join[k])
		}
		for _, k := range cfg.TargetKeys {
			row = append(row, r.Target[k])
		}
		row = append(row, r.Allocated)
		outRows = append(outRows, row)
	}
	sumRows := make([][]any, 0, len(summary))
	for _, r := range summary {
		row := []any{r.SourceID}
		for _, k := range cfg.JoinKeys {
			row = append(row, r.Join[k])
		}
		row = append(row, r.Original, r.Allocated, r.Unallocated, r.Status, r.RejectedCode)
		sumRows = append(sumRows, row)
	}
	rejRows := make([][]any, 0, len(rejected))
	for _, r := range rejected {
		row := []any{r.SourceID}
		for _, k := range cfg.JoinKeys {
			row = append(row, r.Join[k])
		}
		row = append(row, r.Original, r.Code, r.Reason)
		rejRows = append(rejRows, row)
	}

	outs := dataset.Outputs{}
	for _, item := range []struct {
		port   string
		schema dataset.Schema
		rows   [][]any
	}{
		{"out", outSchema, outRows},
		{"summary", sumSchema, sumRows},
		{"rejected", rejSchema, rejRows},
	} {
		table := eng.TableName(o.spec.ID, item.port)
		if err := env.Session.CreateTable(ctx, o.spec.ID, table, item.schema); err != nil {
			return nil, err
		}
		if err := env.Session.InsertRows(ctx, o.spec.ID, table, item.schema.Fields, item.rows); err != nil {
			return nil, err
		}
		schema, err := env.Session.DescribeTable(ctx, o.spec.ID, table)
		if err != nil {
			return nil, err
		}
		outs[item.port] = dataset.Dataset{
			ID: o.spec.ID + "." + item.port, Schema: schema,
			Reference: dataset.DataReference{Type: dataset.RefTable, SessionID: env.Session.ID(), Name: table},
		}
	}
	return outs, nil
}

func projectStrings(row map[string]any, keys []string) map[string]string {
	out := map[string]string{}
	for _, k := range keys {
		if s, ok := cellString(row[k]); ok {
			out[k] = s
		}
	}
	return out
}
