package nodes

import (
	"errors"
	"testing"

	"github.com/shopspring/decimal"
)

func TestClassifyBatchErrorNeverRetries(t *testing.T) {
	if got := classifyBatchError(errors.New("send timeout")); got != "uncertain" {
		t.Fatalf("Send/Flush 失败应记为 uncertain，得到 %s", got)
	}
	if classifyBatchError(nil) != "confirmed" {
		t.Fatal("nil 应为 confirmed")
	}
}

func TestConvertRejectsFloatDestination(t *testing.T) {
	_, _, err := convertForClickHouse("1.23", "Float64", "amount", "amount")
	if err == nil || !containsAll(err.Error(), "浮点") {
		t.Fatalf("应拒绝写入浮点列: %v", err)
	}
}

func TestConvertDecimalScaleAndOverflow(t *testing.T) {
	v, _, err := convertForClickHouse("12.3000", "Decimal(4, 2)", "amount", "amt")
	if err != nil {
		t.Fatal(err)
	}
	d, ok := v.(decimal.Decimal)
	if !ok || !d.Equal(decimal.RequireFromString("12.30")) {
		t.Fatalf("got %v", v)
	}
	if _, _, err := convertForClickHouse("12.345", "Decimal(4, 2)", "amount", "amt"); err == nil {
		t.Fatal("应拒绝超过小数位的值，而不是静默四舍五入")
	}
	if _, _, err := convertForClickHouse("100.00", "Decimal(4, 2)", "amount", "amt"); err == nil {
		t.Fatal("应拒绝超出 DECIMAL(4,2) 的整数位")
	}
	if _, _, err := convertForClickHouse(float64(1.23), "Decimal(18, 4)", "amount", "amt"); err == nil {
		t.Fatal("应拒绝用浮点值充当金额")
	}
}

func TestInt64NotConfusedWithInt8(t *testing.T) {
	if err := checkIntRange("Int64", 200); err != nil {
		t.Fatalf("Int64 被误判为 Int8: %v", err)
	}
	if err := checkIntRange("Nullable(Int8)", 200); err == nil {
		t.Fatal("Int8 应拒绝 200")
	}
	if err := checkIntRange("UInt8", 200); err != nil {
		t.Fatalf("UInt8 200 合法: %v", err)
	}
}

func containsAll(s, sub string) bool {
	return len(s) >= len(sub) && (s == sub || len(sub) == 0 || (len(s) > 0 && (func() bool {
		for i := 0; i+len(sub) <= len(s); i++ {
			if s[i:i+len(sub)] == sub {
				return true
			}
		}
		return false
	})()))
}
