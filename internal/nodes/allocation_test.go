package nodes

import (
	"fmt"
	"testing"

	"github.com/shopspring/decimal"
)

func d(s string) decimal.Decimal { return decimal.RequireFromString(s) }

func baseCfg() AllocationConfig {
	return AllocationConfig{
		SourceIDField: "fee_id", AmountField: "amount", TargetKeys: []string{"dept"},
		JoinKeys: []string{"currency"}, Method: "average", Precision: 2,
	}
}

func TestAllocate100Div3LargestRemainder(t *testing.T) {
	cfg := baseCfg()
	amounts := []AllocAmount{{SourceID: "F1", Amount: d("100.00"), Join: map[string]string{"currency": "CNY"}}}
	weights := []AllocWeight{
		{Target: map[string]string{"dept": "A"}, Join: map[string]string{"currency": "CNY"}},
		{Target: map[string]string{"dept": "B"}, Join: map[string]string{"currency": "CNY"}},
		{Target: map[string]string{"dept": "C"}, Join: map[string]string{"currency": "CNY"}},
	}
	out, sum, rej, err := Allocate(cfg, amounts, weights)
	if err != nil {
		t.Fatal(err)
	}
	if len(rej) != 0 {
		t.Fatalf("rejected: %+v", rej)
	}
	if len(out) != 3 || len(sum) != 1 {
		t.Fatalf("out=%d summary=%d", len(out), len(sum))
	}
	got := map[string]string{}
	total := decimal.Zero
	for _, r := range out {
		got[r.Target["dept"]] = r.Allocated.StringFixed(2)
		total = total.Add(r.Allocated)
	}
	if !total.Equal(d("100.00")) {
		t.Fatalf("sum %s != 100.00", total)
	}
	if !sum[0].Unallocated.IsZero() || !sum[0].Original.Sub(sum[0].Allocated).IsZero() {
		t.Fatalf("conservation broken: %+v", sum[0])
	}
	// remainders tied; stable key A gets the extra 0.01
	if got["A"] != "33.34" || got["B"] != "33.33" || got["C"] != "33.33" {
		t.Fatalf("got %v, want A=33.34 B=33.33 C=33.33", got)
	}
}

func TestAllocateOneCentAmongHundred(t *testing.T) {
	cfg := baseCfg()
	amounts := []AllocAmount{{SourceID: "F1", Amount: d("0.01"), Join: map[string]string{"currency": "CNY"}}}
	var weights []AllocWeight
	for i := 0; i < 100; i++ {
		weights = append(weights, AllocWeight{Target: map[string]string{"dept": fmt.Sprintf("%03d", i)}, Join: map[string]string{"currency": "CNY"}})
	}
	out, sum, rej, err := Allocate(cfg, amounts, weights)
	if err != nil || len(rej) != 0 {
		t.Fatalf("err=%v rej=%v", err, rej)
	}
	nonzero := 0
	total := decimal.Zero
	for _, r := range out {
		total = total.Add(r.Allocated)
		if !r.Allocated.IsZero() {
			nonzero++
			if !r.Allocated.Equal(d("0.01")) {
				t.Fatalf("non-zero share %s", r.Allocated)
			}
		}
	}
	if nonzero != 1 || !total.Equal(d("0.01")) || !sum[0].Unallocated.IsZero() {
		t.Fatalf("nonzero=%d total=%s summary=%+v", nonzero, total, sum[0])
	}
}

func TestAllocateNegativeAmount(t *testing.T) {
	cfg := baseCfg()
	amounts := []AllocAmount{{SourceID: "F1", Amount: d("-100.00"), Join: map[string]string{"currency": "CNY"}}}
	weights := []AllocWeight{
		{Target: map[string]string{"dept": "A"}, Join: map[string]string{"currency": "CNY"}},
		{Target: map[string]string{"dept": "B"}, Join: map[string]string{"currency": "CNY"}},
		{Target: map[string]string{"dept": "C"}, Join: map[string]string{"currency": "CNY"}},
	}
	out, sum, rej, err := Allocate(cfg, amounts, weights)
	if err != nil || len(rej) != 0 {
		t.Fatalf("err=%v rej=%v", err, rej)
	}
	total := decimal.Zero
	got := map[string]string{}
	for _, r := range out {
		total = total.Add(r.Allocated)
		got[r.Target["dept"]] = r.Allocated.StringFixed(2)
	}
	if !total.Equal(d("-100.00")) {
		t.Fatalf("sum %s", total)
	}
	if got["A"] != "-33.34" || got["B"] != "-33.33" || got["C"] != "-33.33" {
		t.Fatalf("got %v", got)
	}
	if !sum[0].Original.Equal(sum[0].Allocated.Add(sum[0].Unallocated)) {
		t.Fatalf("conservation: %+v", sum[0])
	}
}

func TestAllocateWeightedAndMultiCurrency(t *testing.T) {
	cfg := baseCfg()
	cfg.Method = "weighted"
	cfg.WeightField = "weight"
	amounts := []AllocAmount{
		{SourceID: "CNY1", Amount: d("100.00"), Join: map[string]string{"currency": "CNY"}},
		{SourceID: "USD1", Amount: d("10.00"), Join: map[string]string{"currency": "USD"}},
	}
	weights := []AllocWeight{
		{Target: map[string]string{"dept": "A"}, Weight: d("1"), Join: map[string]string{"currency": "CNY"}},
		{Target: map[string]string{"dept": "B"}, Weight: d("3"), Join: map[string]string{"currency": "CNY"}},
		{Target: map[string]string{"dept": "X"}, Weight: d("1"), Join: map[string]string{"currency": "USD"}},
		{Target: map[string]string{"dept": "Y"}, Weight: d("1"), Join: map[string]string{"currency": "USD"}},
	}
	out, sum, rej, err := Allocate(cfg, amounts, weights)
	if err != nil || len(rej) != 0 {
		t.Fatalf("err=%v rej=%+v", err, rej)
	}
	by := map[string]map[string]string{}
	for _, r := range out {
		if by[r.SourceID] == nil {
			by[r.SourceID] = map[string]string{}
		}
		by[r.SourceID][r.Target["dept"]] = r.Allocated.StringFixed(2)
	}
	// 100 * 1/4 = 25, 100 * 3/4 = 75
	if by["CNY1"]["A"] != "25.00" || by["CNY1"]["B"] != "75.00" {
		t.Fatalf("CNY weighted %v", by["CNY1"])
	}
	if by["USD1"]["X"] != "5.00" || by["USD1"]["Y"] != "5.00" {
		t.Fatalf("USD %v", by["USD1"])
	}
	if by["CNY1"]["X"] != "" {
		t.Fatal("currency leaked across join")
	}
	for _, s := range sum {
		if !s.Original.Equal(s.Allocated.Add(s.Unallocated)) {
			t.Fatalf("conservation %+v", s)
		}
	}
}

func TestAllocateRejects(t *testing.T) {
	cfg := baseCfg()
	cfg.Method = "weighted"
	cfg.WeightField = "weight"
	amounts := []AllocAmount{{SourceID: "F1", Amount: d("10.00"), Join: map[string]string{"currency": "CNY"}}}

	_, _, rej, err := Allocate(cfg, amounts, []AllocWeight{{Target: map[string]string{"dept": "A"}, Weight: d("-1"), Join: map[string]string{"currency": "CNY"}}})
	if err != nil || len(rej) != 1 || rej[0].Code != codeNegativeWeight {
		t.Fatalf("negative weight: err=%v rej=%+v", err, rej)
	}

	_, _, rej, err = Allocate(cfg, amounts, nil)
	if err != nil || len(rej) != 1 || rej[0].Code != codeUnmatched {
		t.Fatalf("unmatched: err=%v rej=%+v", err, rej)
	}

	_, _, rej, err = Allocate(cfg, amounts, []AllocWeight{
		{Target: map[string]string{"dept": "A"}, Weight: d("0"), Join: map[string]string{"currency": "CNY"}},
		{Target: map[string]string{"dept": "B"}, Weight: d("0"), Join: map[string]string{"currency": "CNY"}},
	})
	if err != nil || len(rej) != 1 || rej[0].Code != codeZeroWeight {
		t.Fatalf("zero weight: err=%v rej=%+v", err, rej)
	}

	_, _, rej, err = Allocate(cfg, amounts, []AllocWeight{
		{Target: map[string]string{"dept": "A"}, Weight: d("1"), Join: map[string]string{"currency": "CNY"}},
		{Target: map[string]string{"dept": "A"}, Weight: d("2"), Join: map[string]string{"currency": "CNY"}},
	})
	if err != nil || len(rej) != 1 || rej[0].Code != codeDuplicateTarget {
		t.Fatalf("duplicate: err=%v rej=%+v", err, rej)
	}

	bad := amounts
	bad[0].Amount = d("1.001")
	_, _, rej, err = Allocate(cfg, bad, []AllocWeight{{Target: map[string]string{"dept": "A"}, Weight: d("1"), Join: map[string]string{"currency": "CNY"}}})
	if err != nil || len(rej) != 1 || rej[0].Code != codeAmountScale {
		t.Fatalf("scale: err=%v rej=%+v", err, rej)
	}
}

func TestAllocateHugeIntegerDoesNotWrap(t *testing.T) {
	cfg := baseCfg()
	cfg.Precision = 2
	// 10^20 + 0.01 cannot fit in int64 minor units
	amounts := []AllocAmount{{SourceID: "BIG", Amount: d("100000000000000000000.01"), Join: map[string]string{"currency": "CNY"}}}
	weights := []AllocWeight{
		{Target: map[string]string{"dept": "A"}, Join: map[string]string{"currency": "CNY"}},
		{Target: map[string]string{"dept": "B"}, Join: map[string]string{"currency": "CNY"}},
	}
	out, sum, rej, err := Allocate(cfg, amounts, weights)
	if err != nil || len(rej) != 0 {
		t.Fatalf("err=%v rej=%+v", err, rej)
	}
	total := decimal.Zero
	for _, r := range out {
		total = total.Add(r.Allocated)
	}
	if !total.Equal(amounts[0].Amount) {
		t.Fatalf("wrapped or lost precision: %s", total)
	}
	if !sum[0].Original.Equal(sum[0].Allocated.Add(sum[0].Unallocated)) {
		t.Fatalf("conservation %+v", sum[0])
	}
}

func TestAllocateRerunConsistent(t *testing.T) {
	cfg := baseCfg()
	amounts := []AllocAmount{{SourceID: "F1", Amount: d("100.00"), Join: map[string]string{"currency": "CNY"}}}
	weights := []AllocWeight{
		{Target: map[string]string{"dept": "C"}, Join: map[string]string{"currency": "CNY"}},
		{Target: map[string]string{"dept": "A"}, Join: map[string]string{"currency": "CNY"}},
		{Target: map[string]string{"dept": "B"}, Join: map[string]string{"currency": "CNY"}},
	}
	a1, _, _, _ := Allocate(cfg, amounts, weights)
	a2, _, _, _ := Allocate(cfg, amounts, []AllocWeight{weights[2], weights[0], weights[1]})
	if len(a1) != len(a2) {
		t.Fatal("length")
	}
	for i := range a1 {
		if a1[i].Target["dept"] != a2[i].Target["dept"] || !a1[i].Allocated.Equal(a2[i].Allocated) {
			t.Fatalf("unstable %v vs %v", a1, a2)
		}
	}
}
