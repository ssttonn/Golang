package cache

import (
	"context"
	"time"
)

type FeatureStoreMock struct{}

func NewFeatureStoreMock() *FeatureStoreMock {
	return &FeatureStoreMock{}
}

func (f *FeatureStoreMock) GetFeatureVector(ctx context.Context, userID string) ([]float32, error) {
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-time.After(1 * time.Millisecond):
		return []float32{0.1, 0.5, 0.9}, nil
	}
}
