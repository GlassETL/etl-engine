package nodes

import (
	"encoding/json"
	"fmt"

	"github.com/shopspring/decimal"
)

func NormalizePreviewValue(v any) any {
	switch t := v.(type) {
	case nil:
		return nil
	case []byte:
		return string(t)
	case json.Number:
		return t.String()
	case float64, float32:
		// Drivers should not give float for DECIMAL; if they do, still render as string without inventing zeros.
		return fmt.Sprint(t)
	default:
		if d, ok := v.(decimal.Decimal); ok {
			return d.String()
		}
		return v
	}
}

func normalizePreviewValue(v any) any { return NormalizePreviewValue(v) }
