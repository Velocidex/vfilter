package scope_test

import (
	"context"
	"testing"
	"time"

	"github.com/Velocidex/ordereddict"
	"www.velocidex.com/golang/vfilter"
	"www.velocidex.com/golang/vfilter/types"
)

// A streaming producer must be canceled when Bool stops consuming after
// the first row.
type boolStreamingQuery struct {
	canceled chan struct{}
	release  chan struct{}
}

type boolStreamingPlugin struct{ query *boolStreamingQuery }

func (p boolStreamingPlugin) Call(ctx context.Context, scope types.Scope, args *ordereddict.Dict) <-chan types.Row {
	return p.query.Eval(ctx, scope)
}

func (p boolStreamingPlugin) Info(scope types.Scope, typeMap *types.TypeMap) *types.PluginInfo {
	return &types.PluginInfo{Name: "bool_stream"}
}

func (q *boolStreamingQuery) Eval(ctx context.Context, scope types.Scope) <-chan types.Row {
	rows := make(chan types.Row)
	go func() {
		defer close(rows)
		select {
		case rows <- ordereddict.NewDict().Set("value", 1):
		case <-ctx.Done():
			close(q.canceled)
			return
		}
		select {
		case <-ctx.Done():
			close(q.canceled)
		case <-q.release:
		}
	}()
	return rows
}

func TestStoredQueryBoolCancelsUnconsumedRows(t *testing.T) {
	scope := vfilter.NewScope()
	defer scope.Close()
	q := &boolStreamingQuery{canceled: make(chan struct{}), release: make(chan struct{})}
	defer close(q.release)

	if !scope.Bool(q) {
		t.Fatal("nonempty stored query must evaluate to true")
	}
	select {
	case <-q.canceled:
	case <-time.After(time.Second):
		t.Fatal("stored query producer remains blocked after Bool reads its first row")
	}
}

func TestVQLStoredQueryBoolCancelsProducer(t *testing.T) {
	scope := vfilter.NewScope()
	defer scope.Close()
	producer := &boolStreamingQuery{canceled: make(chan struct{}), release: make(chan struct{})}
	defer close(producer.release)
	scope.AppendPlugins(boolStreamingPlugin{query: producer})

	let, err := vfilter.Parse("LET Q = SELECT * FROM bool_stream()")
	if err != nil {
		t.Fatal(err)
	}
	for range let.Eval(context.Background(), scope) {
		t.Fatal("LET should not produce rows")
	}
	query, ok := scope.Resolve("Q")
	if !ok {
		t.Fatal("LET did not store its query")
	}
	if !scope.Bool(query) {
		t.Fatal("nonempty VQL stored query must evaluate to true")
	}
	select {
	case <-producer.canceled:
	case <-time.After(time.Second):
		t.Fatal("VQL stored query left its source running after Bool returned")
	}
}
