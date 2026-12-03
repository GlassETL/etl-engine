package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sort"

	"github.com/shopspring/decimal"
)

// SalesRow is one aggregated SKU result. Amounts are exact decimals, not float64.
type SalesRow struct {
	SKU    string
	Qty    int64
	Amount decimal.Decimal
}

// ExpectedSalesFromSample is the hand-computed result of examples/data/orders.csv
// after filtering quantity > 0. SKUs keep leading zeros.
func ExpectedSalesFromSample() []SalesRow {
	must := func(s string) decimal.Decimal {
		d, err := decimal.NewFromString(s)
		if err != nil {
			panic(err)
		}
		return d
	}
	return []SalesRow{
		{SKU: "000111", Qty: 2, Amount: must("0.3000")},
		{SKU: "000123", Qty: 3, Amount: must("59.9700")},
		{SKU: "000222", Qty: 3, Amount: must("99.9900")},
		{SKU: "000333", Qty: 100, Amount: must("1.0000")},
		{SKU: "000456", Qty: 4, Amount: must("40.0000")},
	}
}

const aggregateSQL = `
SELECT
    sku,
    SUM(quantity)::BIGINT AS sales_qty,
    SUM(unit_price * quantity)::DECIMAL(18, 4) AS sales_amount
FROM orders
WHERE quantity > 0
GROUP BY sku
ORDER BY sku
`

func loadOrdersCSV(ctx context.Context, sess *Session, csvPath string) error {
	abs, err := filepath.Abs(csvPath)
	if err != nil {
		return opErr("source.csv", "abs_path", err)
	}
	if _, err := os.Stat(abs); err != nil {
		return opErr("source.csv", "stat", err)
	}
	if err := rejectSQLLiteral(abs); err != nil {
		return opErr("source.csv", "validate_path", err)
	}
	// Explicit types preserve SKU leading zeros and DECIMAL unit prices.
	q := fmt.Sprintf(`
CREATE OR REPLACE TABLE orders AS
SELECT * FROM read_csv(
    '%s',
    header := true,
    columns := {
        'order_id': 'BIGINT',
        'sku': 'VARCHAR',
        'quantity': 'BIGINT',
        'unit_price': 'DECIMAL(18, 4)',
        'order_date': 'DATE'
    },
    nullstr := ''
)
`, sqlQuote(abs))
	return sess.Exec(ctx, "source.csv", "read_csv", q)
}

func querySales(ctx context.Context, sess *Session, node, query string) ([]SalesRow, error) {
	rows, err := sess.Query(ctx, node, "aggregate_query", query)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []SalesRow
	for rows.Next() {
		var sku, amountStr string
		var qty int64
		// CAST to VARCHAR avoids float conversion when scanning DECIMAL.
		if err := rows.Scan(&sku, &qty, &amountStr); err != nil {
			return nil, opErr(node, "scan_sales", err)
		}
		amount, err := decimal.NewFromString(amountStr)
		if err != nil {
			return nil, opErr(node, "parse_decimal", fmt.Errorf("%q: %w", amountStr, err))
		}
		out = append(out, SalesRow{SKU: sku, Qty: qty, Amount: amount})
	}
	if err := rows.Err(); err != nil {
		return nil, opErr(node, "rows", err)
	}
	return out, nil
}

func querySalesFrom(ctx context.Context, sess *Session, node, relationSQL string) ([]SalesRow, error) {
	q := fmt.Sprintf(`
SELECT sku, sales_qty, sales_amount::VARCHAR
FROM (%s)
ORDER BY sku
`, relationSQL)
	return querySales(ctx, sess, node, q)
}

func compareSales(got, want []SalesRow) error {
	if len(got) != len(want) {
		return fmt.Errorf("row count: got %d, want %d", len(got), len(want))
	}
	for i := range want {
		if got[i].SKU != want[i].SKU {
			return fmt.Errorf("row %d sku: got %q, want %q", i, got[i].SKU, want[i].SKU)
		}
		if got[i].Qty != want[i].Qty {
			return fmt.Errorf("sku %s qty: got %d, want %d", want[i].SKU, got[i].Qty, want[i].Qty)
		}
		if !got[i].Amount.Equal(want[i].Amount) {
			return fmt.Errorf("sku %s amount: got %s, want %s", want[i].SKU, got[i].Amount, want[i].Amount)
		}
	}
	return nil
}

func sortSales(rows []SalesRow) {
	sort.Slice(rows, func(i, j int) bool { return rows[i].SKU < rows[j].SKU })
}
