package workerpool

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
)

func TestPoolProcessesEverySubmittedJob(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var total atomic.Int64
	pool := New(4, 32, func(_ context.Context, value int) { total.Add(int64(value)) })
	pool.Start(ctx)
	for value := 1; value <= 100; value++ {
		if err := pool.Submit(ctx, value); err != nil {
			t.Fatal(err)
		}
	}
	pool.Close()
	if got := total.Load(); got != 5050 {
		t.Fatalf("got total %d, want 5050", got)
	}
	if err := pool.Submit(ctx, 1); !errors.Is(err, ErrClosed) {
		t.Fatalf("got %v, want ErrClosed", err)
	}
}
