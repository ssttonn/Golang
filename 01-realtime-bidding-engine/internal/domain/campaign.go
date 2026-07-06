package domain

type Campaign struct {
	ID          string        `json:"id"`
	Name        string        `json:"name"`
	Targeting   TargetingRule `json:"targeting"`
	BidPrice    float64       `json:"bid_price"`
	LocalBudget int64         `json:"local_budget"`
}

type TargetingRule struct {
	GeoAllowed    []string `json:"geo_allowed"`
	DeviceAllowed []string `json:"device_allowed"`
	MinBidFloor   float64  `json:"min_bid_floor"`
}
