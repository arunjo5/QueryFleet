package expression

import (
	"fmt"
	"math"
	"strconv"
	"strings"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/decimal128"
)

func decimal(scale int32) *arrow.Decimal128Type {
	return &arrow.Decimal128Type{Precision: 38, Scale: scale}
}

func decimalLiteral(text string) (*Program, error) {
	mantissa, expText, hasExp := strings.Cut(strings.ToLower(text), "e")
	var exp int64
	if hasExp {
		n, err := strconv.ParseInt(expText, 10, 32)
		if err != nil {
			return nil, err
		}
		exp = n
	}
	_, fraction, _ := strings.Cut(mantissa, ".")
	scale := max(0, int64(len(fraction))-exp)
	if scale > 38 {
		return nil, fmt.Errorf("decimal scale exceeds 38")
	}
	d, err := decimal128.FromString(text, 38, int32(scale))
	if err != nil {
		return nil, err
	}
	return constant(decimal(int32(scale)), value{n: d}), nil
}

func scale(t arrow.DataType) int32 {
	if d, ok := t.(*arrow.Decimal128Type); ok {
		return d.Scale
	}
	return 0
}

func numeric(t arrow.DataType) bool {
	switch t.ID() {
	case arrow.INT32, arrow.INT64, arrow.FLOAT32, arrow.FLOAT64, arrow.DECIMAL128:
		return true
	}
	return false
}

func isFloat(t arrow.DataType) bool { return t.ID() == arrow.FLOAT64 || t.ID() == arrow.FLOAT32 }

// Common types are fixed during planning, even for branches never selected
// at runtime. Untyped NULL adopts the other operand's type.
func common(a, b arrow.DataType) (arrow.DataType, error) {
	if a.ID() == arrow.NULL {
		return b, nil
	}
	if b.ID() == arrow.NULL || arrow.TypeEqual(a, b) {
		return a, nil
	}
	if numeric(a) && numeric(b) {
		if isFloat(a) || isFloat(b) {
			return floating, nil
		}
		if a.ID() == arrow.DECIMAL128 || b.ID() == arrow.DECIMAL128 {
			return decimal(max(scale(a), scale(b))), nil
		}
		return integer, nil
	}
	return nil, fmt.Errorf("incompatible types %s and %s", a, b)
}

// coerce only widens. Decimal arithmetic aligns scales using powers of ten,
// never through a floating point conversion.
func coerce(p *Program, to arrow.DataType) *Program {
	if p.typ.ID() == arrow.NULL || arrow.TypeEqual(p.typ, to) {
		return p
	}
	return &Program{typ: to, eval: func(b arrow.RecordBatch, i int) (value, error) {
		v, err := p.eval(b, i)
		if err != nil || v.null {
			return v, err
		}
		if isFloat(to) && !isFloat(p.typ) {
			// Divide by the scale factor once. Multiplying by its rounded
			// reciprocal can change the final bit of a ratio such as Q14.
			v.f = v.n.ToFloat64(0) / math.Pow10(int(scale(p.typ)))
		}
		if delta := scale(to) - scale(p.typ); delta > 0 && to.ID() == arrow.DECIMAL128 {
			v.n, err = checkedMul(v.n, decimal128.GetScaleMultiplier(int(delta)))
		}
		return v, err
	}}
}

// Arrow's fixed-width Mul wraps on overflow. Ordinary TPC-H values fit in
// 64 bits before multiplication. Widen only larger operands for the check.
func checkedMul(a, b decimal128.Num) (decimal128.Num, error) {
	if a.Abs().HighBits() != 0 || b.Abs().HighBits() != 0 {
		x := a.BigInt()
		x.Mul(x, b.BigInt())
		if x.BitLen() > 127 {
			return decimal128.Num{}, fmt.Errorf("decimal overflow")
		}
	}
	n := a.Mul(b)
	if !n.FitsInPrecision(38) || (a.Sign()*b.Sign() != n.Sign()) {
		return decimal128.Num{}, fmt.Errorf("decimal overflow")
	}
	return n, nil
}

func arithmetic(op string, a, b *Program) (*Program, error) {
	t, err := common(a.typ, b.typ)
	if err != nil {
		return nil, err
	}
	if t.ID() == arrow.NULL {
		return constant(arrow.Null, null), nil
	}
	if !numeric(t) {
		return nil, fmt.Errorf("%s requires numeric operands, got %s", op, t)
	}
	if op == "/" || isFloat(t) {
		return strict(floating, coerce(a, floating), coerce(b, floating), func(x, y value) (value, error) {
			switch op {
			case "+":
				x.f += y.f
			case "-":
				x.f -= y.f
			case "*":
				x.f *= y.f
			case "/":
				if y.f == 0 {
					return null, fmt.Errorf("division by zero")
				}
				x.f /= y.f
			}
			return x, nil
		}), nil
	}
	if t.ID() == arrow.DECIMAL128 {
		s := max(scale(a.typ), scale(b.typ))
		if op == "*" {
			s = scale(a.typ) + scale(b.typ)
		}
		if s > 38 {
			return nil, fmt.Errorf("decimal scale exceeds 38")
		}
		t = decimal(s)
		if op != "*" {
			a, b = coerce(a, t), coerce(b, t)
		}
	} else {
		t = integer
	}
	return strict(t, a, b, func(x, y value) (value, error) {
		var n decimal128.Num
		switch op {
		case "+":
			n = x.n.Add(y.n)
		case "-":
			n = x.n.Sub(y.n)
		case "*":
			product, err := checkedMul(x.n, y.n)
			if err != nil {
				return null, err
			}
			n = product
		}
		if t.ID() == arrow.INT64 && decimal128.FromI64(int64(n.LowBits())) != n {
			return null, fmt.Errorf("integer overflow")
		}
		// Both addends have magnitude below 10^38. A wrapped sum or
		// difference has magnitude above that bound as well.
		if !n.FitsInPrecision(38) || n.Abs().HighBits() < 0 {
			return null, fmt.Errorf("decimal overflow")
		}
		return value{n: n}, nil
	}), nil
}
