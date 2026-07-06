package domain

type BidRequest struct {
	ID   string `json:"id"`
	Imp  []Imp  `json:"imp"`
	Site Site   `json:"site"`
	User User   `json:"user"`
}

type Imp struct {
	ID       string  `json:"id"`
	Banner   *Banner `json:"banner,omitempty"`
	BidFloor float64 `json:"bidfloor"`
}

type Banner struct {
	W int `json:"w"`
	H int `json:"h"`
}

type Site struct {
	ID     string `json:"id"`
	Domain string `json:"domain"`
}

type User struct {
	ID string `json:"id"`
}
