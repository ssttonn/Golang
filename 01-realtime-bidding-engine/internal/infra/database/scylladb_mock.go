package database

import (
	"context"
	"rtb-engine/internal/domain"
	"time"
)

type ScyllaDBMock struct{}

func NewScyllaDBMock() *ScyllaDBMock {
	return &ScyllaDBMock{}
}

func (s *ScyllaDBMock) GetProfile(ctx context.Context, userID string) (*domain.UserProfile, error) {
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-time.After(8 * time.Millisecond):
		return &domain.UserProfile{
			UserID:   userID,
			Segments: []string{"tech", "gamer"},
		}, nil
	}
}
