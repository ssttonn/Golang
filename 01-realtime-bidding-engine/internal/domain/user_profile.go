package domain

type UserProfile struct {
	UserID   string   `json:"user_id"`
	Segments []string `json:"segments"`
}
