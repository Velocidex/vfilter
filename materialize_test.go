package vfilter

import (
	"context"
	"io"
	"strconv"
	"strings"
	"testing"

	"www.velocidex.com/golang/vfilter/types"
)

type countedStoredQuery struct {
	rows  int
	calls int
}

func (q *countedStoredQuery) Eval(ctx context.Context, scope types.Scope) <-chan types.Row {
	q.calls++
	if q.calls != 1 {
		panic("materialization evaluated the stored query more than once")
	}

	result := make(chan types.Row)
	go func() {
		defer close(result)
		for i := 0; i < q.rows; i++ {
			select {
			case result <- i:
			case <-ctx.Done():
				return
			}
		}
	}()
	return result
}

func TestMaterializeLargeQueryDoesNotReevaluateForWarning(t *testing.T) {
	for _, rows := range []int{10000, 10001} {
		t.Run(strconv.Itoa(rows), func(t *testing.T) {
			scope := makeTestScope()
			defer scope.Close()
			logger := &logWriter{Writer: io.Discard}
			scope.SetLogger(logger)

			query := &countedStoredQuery{rows: rows}
			result := types.Materialize(context.Background(), scope, query)
			if len(result) != rows || query.calls != 1 {
				t.Fatalf("got %d rows and %d evaluations; want %d rows and one evaluation", len(result), query.calls, rows)
			}
			wantWarnings := 0
			if rows > 10000 {
				wantWarnings = 1
			}
			warnings := 0
			for _, line := range logger.logs {
				if strings.Contains(line, "Expand larger than 10,000 rows!") {
					warnings++
				}
			}
			if warnings != wantWarnings {
				t.Fatalf("got %d large-query warnings; want %d: %v", warnings, wantWarnings, logger.logs)
			}
		})
	}
}
