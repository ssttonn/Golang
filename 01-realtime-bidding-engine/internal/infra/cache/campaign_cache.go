package cache

import (
	"rtb-engine/internal/domain"
	"sync/atomic"
)

type CampaignL1Cache struct {
	store atomic.Value
}

func NewCampaignL1Cache() *CampaignL1Cache {
	c := &CampaignL1Cache{}
	c.store.Store(make(map[string]*domain.Campaign))

	return c
}

func (c *CampaignL1Cache) Get(id string) (*domain.Campaign, bool) {
	m := c.GetAll()

	campaign, exists := m[id]
	return campaign, exists
}

func (c *CampaignL1Cache) GetAll() map[string]*domain.Campaign {
	return c.store.Load().(map[string]*domain.Campaign)
}

func (c *CampaignL1Cache) UpdateAll(newCampaigns []*domain.Campaign) {
	newMap := make(map[string]*domain.Campaign, len(newCampaigns))

	for _, camp := range newCampaigns {
		newMap[camp.ID] = camp
	}

	c.store.Store(newMap)
}
