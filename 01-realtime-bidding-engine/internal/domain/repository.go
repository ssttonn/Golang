package domain

import "context"

type UserProfileRepository interface {
	GetProfile(ctx context.Context, userID string) (*UserProfile, error)
}

type CampaignRepository interface {
	GetRemainingBudget(ctx context.Context, campaignID string) (int64, error)
}

type FeatureRepository interface {
	GetFeatureVector(ctx context.Context, userID string) ([]float32, error)
}
