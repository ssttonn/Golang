package main

import (
	"log"

	"rtb-engine/internal/domain"
	"rtb-engine/internal/infra/cache"
	"rtb-engine/internal/infra/database"
	"rtb-engine/internal/infra/transport"
	"rtb-engine/internal/usecase/bidding"
	"rtb-engine/internal/usecase/budget"

	"github.com/valyala/fasthttp"
)

func main() {
	// 1. Khởi tạo L1 Cache cục bộ cho Campaign
	l1Cache := cache.NewCampaignL1Cache()

	// Nạp sẵn (Seed) 2 chiến dịch quảng cáo vào bộ nhớ RAM L1 Cache
	dummyCampaigns := []*domain.Campaign{
		{
			ID:       "campaign_shopee_66",
			Name:     "Shopee 6.6 Super Sale",
			BidPrice: 2.5, // Trả giá 2.5$
			Targeting: domain.TargetingRule{
				GeoAllowed:    []string{"VN"},
				DeviceAllowed: []string{"mobile"},
				MinBidFloor:   0.2,
			},
		},
		{
			ID:       "campaign_netflix_chill",
			Name:     "Netflix Subscription Promo",
			BidPrice: 1.8, // Trả giá 1.8$
			Targeting: domain.TargetingRule{
				GeoAllowed:    []string{"VN", "US"},
				DeviceAllowed: []string{"desktop", "mobile"},
				MinBidFloor:   0.1,
			},
		},
	}
	l1Cache.UpdateAll(dummyCampaigns)

	// 2. Khởi tạo các Mock Repositories
	scyllaMock := database.NewScyllaDBMock()
	redisMock := cache.NewRedisMock()
	featureMock := cache.NewFeatureStoreMock()
	pacingManager := budget.NewPacingManager()

	// 3. Khởi tạo Bidding Engine & HTTP Handler
	engine := bidding.NewEngine(l1Cache, scyllaMock, redisMock, featureMock, pacingManager)
	bidHandler := transport.NewBidHandler(engine)

	// 4. Thiết lập Router của fasthttp
	requestHandler := func(ctx *fasthttp.RequestCtx) {
		switch string(ctx.Path()) {
		case "/bid":
			bidHandler.HandleBid(ctx) // Gọi thông qua struct handler
		case "/health":
			ctx.SetStatusCode(fasthttp.StatusOK)
			ctx.WriteString("OK")
		default:
			ctx.Error("Unsupported path", fasthttp.StatusNotFound)
		}
	}

	port := ":8080"
	log.Printf("Starting High-Performance RTB Bidder Server on port %s...", port)
	if err := fasthttp.ListenAndServe(port, requestHandler); err != nil {
		log.Fatalf("Error starting server: %v", err)
	}
}
