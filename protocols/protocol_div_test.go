package protocols

import (
	"testing"

	"www.velocidex.com/golang/vfilter/types"
)

func TestDivDispatcherFloat64DivisorZero(t *testing.T) {
	d := DivDispatcher{}

	t.Run("zero_dividend_returns_zero", func(t *testing.T) {
		got := d.Div(nil, 0, float64(5))
		if f, ok := got.(float64); !ok || f != 0 {
			t.Fatalf("0 / 5.0: expected float64(0), got %#v (%T)", got, got)
		}
	})

	t.Run("zero_divisor_returns_null", func(t *testing.T) {
		got := d.Div(nil, 5, float64(0))
		if _, ok := got.(*types.Null); !ok {
			t.Fatalf("5 / 0.0: expected *types.Null, got %#v (%T)", got, got)
		}
	})
}
