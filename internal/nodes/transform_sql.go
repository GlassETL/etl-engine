package nodes

import (
	"context"
	"fmt"
	"strings"
	"unicode"

	"github.com/GlassETL/etl-engine/internal/dataset"
	"github.com/GlassETL/etl-engine/internal/node"
)

type sqlOp struct{ spec node.NodeSpec }

func newSQL(spec node.NodeSpec, _ *node.Definition) (node.Operator, error) {
	return &sqlOp{spec: spec}, nil
}

func (o *sqlOp) Category() string { return node.CategoryTransform }

func (o *sqlOp) Compile(ctx context.Context, env *node.Env, inputs dataset.Inputs) (map[string]node.Compiled, error) {
	var cfg struct {
		SQL string `json:"sql"`
	}
	if err := decodeConfig(o.spec.Config, &cfg); err != nil {
		return nil, err
	}
	if env == nil || !env.AllowSQL {
		return nil, fmt.Errorf("自定义 SQL 默认关闭。请改用过滤、汇总等可视化节点；管理员可在运行时添加 --allow-sql 显式开启。SELECT 前缀检查不能构成安全沙箱")
	}
	sqlText, err := validateSelectSQL(cfg.SQL)
	if err != nil {
		return nil, err
	}
	in, ok := inputs.First("in")
	if !ok {
		return nil, fmt.Errorf("缺少输入。SQL 中请使用 input 引用上游数据")
	}
	from, err := quoteIdent(in.Reference.Name)
	if err != nil {
		return nil, err
	}
	wrapped := "WITH input AS (SELECT * FROM " + from + ") " + sqlText
	return map[string]node.Compiled{"out": {Port: "out", SQL: wrapped}}, nil
}

func validateSelectSQL(raw string) (string, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return "", fmt.Errorf("请填写 SQL。这是高级入口，默认主路径请使用可视化节点")
	}
	if strings.HasSuffix(s, ";") {
		s = strings.TrimSpace(strings.TrimSuffix(s, ";"))
	}
	if strings.Contains(s, ";") {
		return "", fmt.Errorf("只允许一条 SQL 语句")
	}
	first := firstKeyword(s)
	if first != "SELECT" && first != "WITH" {
		return "", fmt.Errorf("只允许 SELECT / WITH 查询，已拒绝 %s", first)
	}
	upper := " " + strings.ToUpper(s) + " "
	for _, bad := range []string{" INSERT ", " UPDATE ", " DELETE ", " MERGE ", " COPY ", " CREATE ", " DROP ", " ALTER ", " ATTACH ", " INSTALL ", " LOAD ", " PRAGMA ", " CALL ", " EXPORT ", " IMPORT ", " VACUUM ", " GRANT ", " REVOKE "} {
		if strings.Contains(upper, bad) {
			return "", fmt.Errorf("SQL 中不允许出现 %s", strings.TrimSpace(bad))
		}
	}
	return s, nil
}

func firstKeyword(s string) string {
	s = strings.TrimSpace(s)
	i := 0
	for i < len(s) {
		if s[i] == '(' || unicode.IsSpace(rune(s[i])) {
			i++
			continue
		}
		break
	}
	j := i
	for j < len(s) && (unicode.IsLetter(rune(s[j])) || s[j] == '_') {
		j++
	}
	return strings.ToUpper(s[i:j])
}

// ValidateSelectSQLForTest exposes SQL validation for unit tests.
func ValidateSelectSQLForTest(sql string) (string, error) { return validateSelectSQL(sql) }
