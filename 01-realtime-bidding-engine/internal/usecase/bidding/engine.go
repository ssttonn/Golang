package bidding

import (
	"context"
	"rtb-engine/internal/domain"
	"rtb-engine/internal/infra/cache"
	"rtb-engine/internal/usecase/budget"
	"time"

	"golang.org/x/sync/errgroup"
)

type Engine struct {
	campaignL1Cache *cache.CampaignL1Cache
	userRepo        domain.UserProfileRepository
	campaignRepo    domain.CampaignRepository
	featureRepo     domain.FeatureRepository
	pacingManager   *budget.PacingManager
}

func NewEngine(
	l1 *cache.CampaignL1Cache,
	userRepo domain.UserProfileRepository,
	campRepo domain.CampaignRepository,
	featRepo domain.FeatureRepository,
	pacingManager *budget.PacingManager,
) *Engine {
	return &Engine{
		campaignL1Cache: l1,
		userRepo:        userRepo,
		campaignRepo:    campRepo,
		featureRepo:     featRepo,
		pacingManager:   pacingManager,
	}
}

func (e *Engine) Bid(parentCtx context.Context, req *domain.BidRequest) (*domain.BidResponse, error) {
	allCampaigns := e.campaignL1Cache.GetAll()

	if len(allCampaigns) == 0 {
		return &domain.BidResponse{
			ID: req.ID,
		}, nil
	}

	ctx, cancel := context.WithTimeout(parentCtx, 50*time.Millisecond)
	defer cancel()

	g, ctx := errgroup.WithContext(ctx)

	var userProfile *domain.UserProfile
	var featureVector []float32

	budgets := make(map[string]int64)

	g.Go(func() error {
		profile, err := e.userRepo.GetProfile(ctx, req.User.ID)
		if err != nil {
			userProfile = &domain.UserProfile{UserID: req.User.ID, Segments: make([]string, 0)}
			return nil
		}

		userProfile = profile

		return nil
	})

	g.Go(func() error {
		vector, err := e.featureRepo.GetFeatureVector(ctx, req.User.ID)
		if err != nil {
			featureVector = make([]float32, 0)
			return nil
		}

		featureVector = vector
		return nil
	})

	g.Go(func() error {
		for campID := range allCampaigns {
			budget, err := e.campaignRepo.GetRemainingBudget(ctx, campID)
			if err != nil {
				budgets[campID] = 0
				continue
			}

			budgets[campID] = budget
		}

		return nil
	})

	_ = g.Wait()

	_ = userProfile
	_ = featureVector

	var bestBid *domain.Bid
	var maxPrice float64 = 0.0

	for _, camp := range allCampaigns {
		bidCostCents := int64(camp.BidPrice * 100)

		if !e.pacingManager.TryConsumeBudget(camp.ID, bidCostCents) {
			continue // Hết tiền, bỏ qua
		}

		if camp.BidPrice > maxPrice && len(req.Imp) > 0 {
			maxPrice = camp.BidPrice
			bestBid = &domain.Bid{
				ID:    "bid_" + camp.ID,
				ImpID: req.Imp[0].ID,
				Price: camp.BidPrice,
				AdID:  camp.ID,
				NURL:  "http://localhost:8080/win?bidid=bid_" + camp.ID,
			}
		}
	}

	res := &domain.BidResponse{ID: req.ID}
	if bestBid != nil {
		res.SeatBid = []domain.SeatBid{
			{
				Bid: []domain.Bid{*bestBid},
			},
		}
	}

	return res, nil
}
