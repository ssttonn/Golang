package budget

import (
	"sync"
	"sync/atomic"
)

type PacingManager struct {
	localBudgets sync.Map
}

func NewPacingManager() *PacingManager {
	return &PacingManager{}
}

func (p *PacingManager) AddBudgetSlice(campaignID string, amount int64) {
	val, loaded := p.localBudgets.LoadOrStore(campaignID, &atomic.Int64{})

	counter := val.(*atomic.Int64)

	if !loaded {
		counter.Store(amount)
	} else {
		counter.Add(amount)
	}
}

func (p *PacingManager) TryConsumeBudget(campaignID string, bidCost int64) bool {
	val, ok := p.localBudgets.Load(campaignID)

	if !ok {
		return false
	}

	counter := val.(*atomic.Int64)

	newBalance := counter.Add(-bidCost)

	if newBalance < 0 {
		counter.Add(bidCost)
		return false
	}

	return true
}
