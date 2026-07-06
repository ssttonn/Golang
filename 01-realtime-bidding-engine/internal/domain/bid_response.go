package domain

type BidResponse struct {
	ID      string    `json:"id"`
	SeatBid []SeatBid `jsobn:"seatbid"`
}

type SeatBid struct {
	Bid []Bid `json:"bid"`
}

type Bid struct {
	ID    string  `json:"id"`
	ImpID string  `json:"impid"`
	Price float64 `json:"price"`
	AdID  string  `json:"adid"`
	NURL  string  `json:"nurl"`
}
