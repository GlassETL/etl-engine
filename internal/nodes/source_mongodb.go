package nodes

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/shopspring/decimal"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/GlassETL/etl-engine/internal/connection"
	"github.com/GlassETL/etl-engine/internal/dataset"
	"github.com/GlassETL/etl-engine/internal/node"
)

type mongoSource struct{ spec node.NodeSpec }

func newMongoSource(spec node.NodeSpec, _ *node.Definition) (node.Operator, error) {
	return &mongoSource{spec: spec}, nil
}

func (o *mongoSource) Category() string { return node.CategorySource }

func (o *mongoSource) Prepare(ctx context.Context, env *node.Env) (dataset.Outputs, error) {
	var cfg struct {
		Connection string          `json:"connection"`
		Database   string          `json:"database"`
		Collection string          `json:"collection"`
		Filter     json.RawMessage `json:"filter"`
		Limit      int             `json:"limit"`
		Columns    []struct {
			Name     string `json:"name"`
			Type     string `json:"type"`
			Nullable *bool  `json:"nullable"`
		} `json:"columns"`
	}
	if err := decodeConfig(o.spec.Config, &cfg); err != nil {
		return nil, err
	}
	if cfg.Connection == "" || cfg.Collection == "" {
		return nil, fmt.Errorf("请选择 MongoDB 连接并填写集合名称")
	}
	connCfg, err := connection.Lookup(env.Connections, cfg.Connection, "mongodb")
	if err != nil {
		return nil, err
	}
	client, dbName, err := openMongo(ctx, connCfg, cfg.Database)
	if err != nil {
		return nil, err
	}
	defer func() { _ = client.Disconnect(context.Background()) }()

	filter, err := mongoFilter(cfg.Filter)
	if err != nil {
		return nil, err
	}
	findOpts := options.Find()
	if cfg.Limit > 0 {
		findOpts.SetLimit(int64(cfg.Limit))
	}
	cur, err := client.Database(dbName).Collection(cfg.Collection).Find(ctx, filter, findOpts)
	if err != nil {
		return nil, fmt.Errorf("查询 MongoDB 失败（%s）：%w", connCfg.Redacted(), err)
	}
	defer cur.Close(ctx)

	var docs []bson.M
	if err := cur.All(ctx, &docs); err != nil {
		return nil, err
	}
	schema, data, err := flattenMongoDocs(docs, cfg.Columns)
	if err != nil {
		return nil, err
	}
	return loadRecords(ctx, env, o.spec.ID, "out", schema, data)
}

func mongoFilter(raw json.RawMessage) (bson.M, error) {
	s := strings.TrimSpace(string(raw))
	if s == "" || s == "null" || s == "{}" {
		return bson.M{}, nil
	}
	var m bson.M
	if err := bson.UnmarshalExtJSON([]byte(s), true, &m); err != nil {
		// try standard JSON
		if err2 := json.Unmarshal([]byte(s), &m); err2 != nil {
			return nil, fmt.Errorf("筛选条件不是合法 JSON（高级选项）：%v", err)
		}
	}
	return m, nil
}

func openMongo(ctx context.Context, cfg connection.Resolved, database string) (*mongo.Client, string, error) {
	uri, err := cfg.MongoURI()
	if err != nil {
		return nil, "", err
	}
	ctx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	client, err := mongo.Connect(options.Client().ApplyURI(uri))
	if err != nil {
		return nil, "", fmt.Errorf("无法打开 MongoDB 连接（%s）：%w", cfg.Redacted(), err)
	}
	if err := client.Ping(ctx, nil); err != nil {
		_ = client.Disconnect(context.Background())
		return nil, "", fmt.Errorf("MongoDB 连接测试失败（%s）：%w", cfg.Redacted(), err)
	}
	dbName := database
	if dbName == "" {
		dbName = cfg.Config.Database
	}
	if dbName == "" {
		_ = client.Disconnect(context.Background())
		return nil, "", fmt.Errorf("请填写 MongoDB 数据库名称")
	}
	return client, dbName, nil
}

// PingMongo tests a resolved MongoDB connection.
func PingMongo(ctx context.Context, cfg connection.Resolved) error {
	client, _, err := openMongo(ctx, cfg, cfg.Config.Database)
	if err != nil {
		return err
	}
	return client.Disconnect(ctx)
}

func flattenMongoDocs(docs []bson.M, declared []struct {
	Name     string `json:"name"`
	Type     string `json:"type"`
	Nullable *bool  `json:"nullable"`
}) (dataset.Schema, [][]any, error) {
	var schema dataset.Schema
	var err error
	if len(declared) > 0 {
		schema, err = columnTypes(declared)
		if err != nil {
			return schema, nil, err
		}
	} else {
		seen := map[string]bool{}
		// stable: _id first then first-seen keys
		for _, doc := range docs {
			if _, ok := doc["_id"]; ok && !seen["_id"] {
				schema.Fields = append(schema.Fields, dataset.Field{Name: "_id", Type: "VARCHAR", Nullable: true})
				seen["_id"] = true
			}
			for k := range doc {
				if seen[k] {
					continue
				}
				seen[k] = true
				schema.Fields = append(schema.Fields, dataset.Field{Name: k, Type: inferMongoType(docs, k), Nullable: true})
			}
		}
		if len(schema.Fields) == 0 {
			schema.Fields = []dataset.Field{{Name: "_id", Type: "VARCHAR", Nullable: true}}
		}
	}
	var data [][]any
	for _, doc := range docs {
		row := make([]any, len(schema.Fields))
		for i, f := range schema.Fields {
			row[i] = mongoValue(doc[f.Name], f)
		}
		data = append(data, row)
	}
	return schema, data, nil
}

func inferMongoType(docs []bson.M, key string) string {
	for _, doc := range docs {
		if v, ok := doc[key]; ok && v != nil {
			switch v.(type) {
			case int32, int64, int:
				return "BIGINT"
			case decimal.Decimal, bson.Decimal128:
				return "DECIMAL(18,4)"
			case bool:
				return "BOOLEAN"
			case time.Time:
				return "TIMESTAMP"
			}
			return "VARCHAR"
		}
	}
	return "VARCHAR"
}

func mongoValue(v any, f dataset.Field) any {
	if v == nil {
		return nil
	}
	switch t := v.(type) {
	case bson.ObjectID:
		return t.Hex()
	case bson.Decimal128:
		d, err := decimal.NewFromString(t.String())
		if err != nil {
			return t.String()
		}
		return d
	case bson.A, bson.M, map[string]any, []any:
		b, _ := json.Marshal(t)
		return string(b)
	case int32:
		return int64(t)
	case int64, bool, time.Time, string:
		return t
	default:
		u := strings.ToUpper(f.QualifiedType())
		if strings.Contains(u, "DECIMAL") {
			if d, err := decimal.NewFromString(fmt.Sprint(t)); err == nil {
				return d
			}
		}
		return fmt.Sprint(t)
	}
}
