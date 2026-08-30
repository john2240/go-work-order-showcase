package application

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/john2240/go-work-order-showcase/internal/adapters/memory"
)

func BenchmarkServiceCreateParallel(b *testing.B) {
	service := NewService(memory.New(), nil, 3*time.Second)
	request := CreateRequest{ApplicantID: testApplicantID, Title: "Benchmark order", Description: "benchmark"}
	var sequence atomic.Uint64
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(parallel *testing.PB) {
		for parallel.Next() {
			key := fmt.Sprintf("benchmark-%d", sequence.Add(1))
			if _, _, err := service.Create(context.Background(), key, request); err != nil {
				b.Fatal(err)
			}
		}
	})
}

func BenchmarkServiceIdempotentReplay(b *testing.B) {
	service := NewService(memory.New(), nil, 3*time.Second)
	request := CreateRequest{ApplicantID: testApplicantID, Title: "Benchmark replay"}
	if _, _, err := service.Create(context.Background(), "same-key", request); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		if _, replay, err := service.Create(context.Background(), "same-key", request); err != nil || !replay {
			b.Fatalf("replay=%v err=%v", replay, err)
		}
	}
}
