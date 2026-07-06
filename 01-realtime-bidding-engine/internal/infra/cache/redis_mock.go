package cache

import (
	"context"
	"time"
)

type RedisMock struct{}

func NewRedisMock() *RedisMock {
	return &RedisMock{}
}

func (r *RedisMock) GetRemainingBudget(ctx context.Context, campaignID string) (int64, error) {
	select {
	case <-ctx.Done():
		return 0, ctx.Err()
	case <-time.After(2 * time.Millisecond):
		return 1000000, nil
	}
}
