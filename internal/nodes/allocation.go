package nodes

import (
	"fmt"
	"math/big"
	"sort"
	"strings"

	"github.com/shopspring/decimal"
)

// AllocationConfig is the visual-form configuration for transform.allocation.
type AllocationConfig struct {
	SourceIDField      string   `json:"source_id_field"`
	AmountField        string   `json:"amount_field"`
	TargetKeys         []string `json:"target_keys"`
	JoinKeys           []string `json:"join_keys"`
	Method             string   `json:"method"`
	WeightField        string   `json:"weight_field"`
	Precision          int      `json:"precision"`
	RemainderStrategy  string   `json:"remainder_strategy"`
	ZeroWeightStrategy string   `json:"zero_weight_strategy"`
	UnmatchedStrategy  string   `json:"unmatched_strategy"`
}

// AllocAmount is one source expense row.
type AllocAmount struct {
	SourceID string
	Amount   decimal.Decimal
	Join     map[string]string
	Raw      map[string]any
}

// AllocWeight is one target weight row.
type AllocWeight struct {
	Target map[string]string
	Weight decimal.Decimal
	Join   map[string]string
	Raw    map[string]any
}

// AllocOut is one allocated target line.
type AllocOut struct {
	SourceID  string
	Join      map[string]string
	Target    map[string]string
	Allocated decimal.Decimal
}

// AllocSummary is per-source conservation.
type AllocSummary struct {
	SourceID     string
	Join         map[string]string
	Original     decimal.Decimal
	Allocated    decimal.Decimal
	Unallocated  decimal.Decimal
	Status       string
	RejectedCode string
}

// AllocRejected is a rejected source row with a Chinese reason.
type AllocRejected struct {
	SourceID string
	Join     map[string]string
	Original decimal.Decimal
	Code     string
	Reason   string
}

const (
	allocOK             = "ok"
	allocRejected       = "rejected"
	codeNegativeWeight  = "NEGATIVE_WEIGHT"
	codeUnmatched       = "UNMATCHED"
	codeZeroWeight      = "ZERO_WEIGHT"
	codeNullValue       = "NULL_VALUE"
	codeDuplicateTarget = "DUPLICATE_TARGET"
	codeInvalidPrec     = "INVALID_PRECISION"
	codeAmountScale     = "AMOUNT_SCALE"
	codeWeightScale     = "WEIGHT_SCALE"
	codeInvalidMethod   = "INVALID_METHOD"
	codeInvalidConfig   = "INVALID_CONFIG"
)

func normalizeAllocConfig(cfg *AllocationConfig) error {
	if cfg.SourceIDField == "" || cfg.AmountField == "" {
		return fmt.Errorf("请选择费用编号字段和金额字段")
	}
	if len(cfg.TargetKeys) == 0 {
		return fmt.Errorf("请至少选择一个目标键字段")
	}
	if cfg.Method == "" {
		cfg.Method = "average"
	}
	switch cfg.Method {
	case "average", "weighted":
	default:
		return fmt.Errorf("分摊方法只能是平均（average）或加权（weighted）")
	}
	if cfg.Method == "weighted" && cfg.WeightField == "" {
		return fmt.Errorf("加权分摊需要选择权重字段")
	}
	if cfg.RemainderStrategy == "" {
		cfg.RemainderStrategy = "largest_remainder"
	}
	if cfg.RemainderStrategy != "largest_remainder" {
		return fmt.Errorf("当前仅支持最大余数补偿（largest_remainder）")
	}
	if cfg.ZeroWeightStrategy == "" {
		cfg.ZeroWeightStrategy = "reject"
	}
	if cfg.UnmatchedStrategy == "" {
		cfg.UnmatchedStrategy = "reject"
	}
	if cfg.ZeroWeightStrategy != "reject" {
		return fmt.Errorf("总权重为零时当前仅支持拒绝（reject）")
	}
	if cfg.UnmatchedStrategy != "reject" {
		return fmt.Errorf("无法匹配目标时当前仅支持拒绝（reject）")
	}
	if cfg.Precision < 0 || cfg.Precision > 18 {
		return fmt.Errorf("金额精度必须在 0 到 18 之间，当前为 %d", cfg.Precision)
	}
	return nil
}

// Allocate performs integer-unit average or weighted allocation with largest-remainder compensation.
// It never uses float64 for money. Each source satisfies original = allocated + unallocated.
func Allocate(cfg AllocationConfig, amounts []AllocAmount, weights []AllocWeight) (out []AllocOut, summary []AllocSummary, rejected []AllocRejected, err error) {
	if err := normalizeAllocConfig(&cfg); err != nil {
		return nil, nil, nil, err
	}
	weightIndex := map[string][]AllocWeight{}
	for _, w := range weights {
		k := compositeKey(cfg.JoinKeys, w.Join)
		weightIndex[k] = append(weightIndex[k], w)
	}

	for _, amt := range amounts {
		sum, outs, rej := allocateOne(cfg, amt, weightIndex[compositeKey(cfg.JoinKeys, amt.Join)])
		summary = append(summary, sum)
		if rej != nil {
			rejected = append(rejected, *rej)
			continue
		}
		out = append(out, outs...)
	}
	return out, summary, rejected, nil
}

func allocateOne(cfg AllocationConfig, amt AllocAmount, matched []AllocWeight) (AllocSummary, []AllocOut, *AllocRejected) {
	base := AllocSummary{SourceID: amt.SourceID, Join: amt.Join, Original: amt.Amount, Status: allocOK}
	reject := func(code, reason string) (AllocSummary, []AllocOut, *AllocRejected) {
		base.Status = allocRejected
		base.Allocated = decimal.Zero
		base.Unallocated = amt.Amount
		base.RejectedCode = code
		return base, nil, &AllocRejected{SourceID: amt.SourceID, Join: amt.Join, Original: amt.Amount, Code: code, Reason: reason}
	}
	if amt.SourceID == "" {
		return reject(codeInvalidConfig, "费用编号为空")
	}
	if strings.TrimSpace(fmt.Sprint(amt.Raw[cfg.AmountField])) == "<nil>" {
		// raw nil handled by caller; Amount zero may be valid
	}

	if len(matched) == 0 {
		return reject(codeUnmatched, "没有找到与该费用匹配的分摊目标（请检查连接键，例如币种）")
	}

	// copy and filter
	type cand struct {
		w        AllocWeight
		targetID string
		weight   decimal.Decimal
	}
	cands := make([]cand, 0, len(matched))
	seen := map[string]bool{}
	for _, w := range matched {
		tid := compositeKey(cfg.TargetKeys, w.Target)
		if tid == "" {
			return reject(codeInvalidConfig, "目标键值为空")
		}
		if seen[tid] {
			return reject(codeDuplicateTarget, "同一匹配组内存在重复的目标键："+tid)
		}
		seen[tid] = true
		wt := decimal.NewFromInt(1)
		if cfg.Method == "weighted" {
			wt = w.Weight
			if wt.IsNegative() {
				return reject(codeNegativeWeight, "存在负权重，已拒绝分摊")
			}
		}
		cands = append(cands, cand{w: w, targetID: tid, weight: wt})
	}

	positive := make([]cand, 0, len(cands))
	totalW := decimal.Zero
	for _, c := range cands {
		if c.weight.IsZero() {
			continue
		}
		positive = append(positive, c)
		totalW = totalW.Add(c.weight)
	}
	if len(positive) == 0 || totalW.IsZero() {
		return reject(codeZeroWeight, "匹配目标的总权重为零，无法分摊")
	}

	sign := int64(1)
	absAmt := amt.Amount
	if absAmt.IsNegative() {
		sign = -1
		absAmt = absAmt.Abs()
	}

	units, err := toIntegerUnits(absAmt, cfg.Precision)
	if err != nil {
		return reject(codeAmountScale, err.Error())
	}

	weightScale := 0
	for _, c := range positive {
		if exp := int(-c.weight.Exponent()); exp > weightScale {
			weightScale = exp
		}
	}
	if weightScale < 0 {
		weightScale = 0
	}
	if weightScale > 18 {
		return reject(codeWeightScale, "权重小数位过多，无法安全转为整数")
	}

	wInts := make([]*big.Int, len(positive))
	totalWI := big.NewInt(0)
	for i, c := range positive {
		wi, err := toIntegerUnits(c.weight, weightScale)
		if err != nil {
			return reject(codeWeightScale, err.Error())
		}
		if wi.Sign() < 0 {
			return reject(codeNegativeWeight, "存在负权重，已拒绝分摊")
		}
		wInts[i] = wi
		totalWI.Add(totalWI, wi)
	}
	if totalWI.Sign() == 0 {
		return reject(codeZeroWeight, "匹配目标的总权重为零，无法分摊")
	}

	type share struct {
		idx  int
		quot *big.Int
		rem  *big.Int
		tid  string
	}
	shares := make([]share, len(positive))
	sumQ := big.NewInt(0)
	for i := range positive {
		prod := new(big.Int).Mul(units, wInts[i])
		q, rem := new(big.Int).QuoRem(prod, totalWI, new(big.Int))
		shares[i] = share{idx: i, quot: q, rem: rem, tid: positive[i].targetID}
		sumQ.Add(sumQ, q)
	}
	leftover := new(big.Int).Sub(units, sumQ)
	if leftover.Sign() < 0 {
		// should not happen with non-negative inputs
		return reject(codeInvalidConfig, "分摊计算出现负余数，已中止")
	}
	sort.Slice(shares, func(i, j int) bool {
		cmp := shares[i].rem.Cmp(shares[j].rem)
		if cmp != 0 {
			return cmp > 0
		}
		if shares[i].tid != shares[j].tid {
			return shares[i].tid < shares[j].tid
		}
		return shares[i].idx < shares[j].idx
	})
	for k := int64(0); leftover.Sign() > 0 && k < int64(len(shares)); k++ {
		shares[k].quot.Add(shares[k].quot, big.NewInt(1))
		leftover.Sub(leftover, big.NewInt(1))
	}

	// restore original candidate order for stable output: by target key
	sort.Slice(shares, func(i, j int) bool {
		if shares[i].tid != shares[j].tid {
			return shares[i].tid < shares[j].tid
		}
		return shares[i].idx < shares[j].idx
	})

	scale := decimal.New(1, int32(-cfg.Precision))
	outs := make([]AllocOut, 0, len(shares))
	allocatedAbs := decimal.Zero
	for _, sh := range shares {
		part := decimal.NewFromBigInt(sh.quot, int32(-cfg.Precision))
		if sign < 0 {
			part = part.Neg()
		}
		c := positive[sh.idx]
		outs = append(outs, AllocOut{SourceID: amt.SourceID, Join: amt.Join, Target: c.w.Target, Allocated: part})
		allocatedAbs = allocatedAbs.Add(part.Abs())
	}
	allocated := allocatedAbs
	if sign < 0 {
		allocated = allocated.Neg()
	}
	// conservation on signed amounts
	unallocated := amt.Amount.Sub(allocated)
	if !unallocated.IsZero() {
		// leftover after integer compensation must be zero when all units were distributed
		return reject(codeInvalidConfig, fmt.Sprintf("分摊结果不守恒：原始 %s，已分摊 %s，差额 %s", amt.Amount, allocated, unallocated))
	}
	_ = scale
	base.Allocated = allocated
	base.Unallocated = decimal.Zero
	return base, outs, nil
}

func toIntegerUnits(d decimal.Decimal, precision int) (*big.Int, error) {
	shifted := d.Shift(int32(precision))
	if !shifted.Equal(shifted.Truncate(0)) {
		return nil, fmt.Errorf("值 %s 的小数位超过精度 %d，已拒绝静默四舍五入", d.String(), precision)
	}
	i := new(big.Int)
	s := shifted.StringFixed(0)
	if _, ok := i.SetString(s, 10); !ok {
		return nil, fmt.Errorf("无法把 %s 转为整数最小货币单位", d.String())
	}
	return i, nil
}

func compositeKey(keys []string, values map[string]string) string {
	if len(keys) == 0 {
		return "*"
	}
	parts := make([]string, len(keys))
	for i, k := range keys {
		parts[i] = k + "=" + values[k]
	}
	return strings.Join(parts, "\x1f")
}
