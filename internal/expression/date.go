package expression

import (
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/apache/arrow-go/v18/arrow"

	"queryfleet/internal/sqlast"
)

func bindDate(e *sqlast.Expr, schema *arrow.Schema) (*Program, error) {
	left, err := bind(e.Args[0], schema)
	if err != nil {
		return nil, err
	}
	if !is(left, arrow.DATE32) {
		return nil, fmt.Errorf("interval requires a date")
	}
	text := e.Args[1].Text
	parts := strings.Fields(strings.ToLower(text))
	if len(parts) != 2 {
		return nil, fmt.Errorf("invalid interval %q", text)
	}
	n, err := strconv.ParseInt(parts[0], 10, 32)
	if err != nil {
		return nil, err
	}
	if e.Op == "-" {
		n = -n
	}
	var days, months int64
	switch strings.TrimSuffix(parts[1], "s") {
	case "day":
		days = n
	case "month":
		months = n
	case "year":
		months = n * 12
	default:
		return nil, fmt.Errorf("unsupported interval %q", text)
	}
	shift := func(b arrow.RecordBatch, i int) (value, error) {
		v, err := left.eval(b, i)
		if err != nil || v.null {
			return v, err
		}
		d := v.int64() + days
		if months != 0 {
			// time.AddDate normalizes Feb 31 into March. SQL month arithmetic
			// clamps to the last valid day of the target month.
			t := arrow.Date32(d).ToTime()
			first := time.Date(t.Year(), t.Month()+time.Month(months), 1, 0, 0, 0, 0, time.UTC)
			last := first.AddDate(0, 1, -1).Day()
			d = first.Unix()/86400 + int64(min(last, t.Day())-1)
		}
		if d < math.MinInt32 || d > math.MaxInt32 {
			return null, fmt.Errorf("date overflow")
		}
		return number(d), nil
	}
	if e.Args[0].Op == "date" {
		// TPC-H date boundaries should only need calendar arithmetic once.
		v, err := shift(nil, 0)
		if err != nil {
			return nil, err
		}
		return constant(date, v), nil
	}
	return &Program{typ: date, eval: shift}, nil
}
