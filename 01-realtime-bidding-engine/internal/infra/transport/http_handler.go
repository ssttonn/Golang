package transport

import (
	"sync"

	jsoniter "github.com/json-iterator/go"
	"github.com/valyala/fasthttp"

	"rtb-engine/internal/domain"
	"rtb-engine/internal/usecase/bidding" // Import Bidding Engine
)

var json = jsoniter.ConfigFastest

var requestPool = sync.Pool{
	New: func() interface{} {
		return &domain.BidRequest{}
	},
}

// Chuyển Handler thành một Struct chứa Engine
type BidHandler struct {
	engine *bidding.Engine
}

func NewBidHandler(engine *bidding.Engine) *BidHandler {
	return &BidHandler{engine: engine}
}

func resetRequest(r *domain.BidRequest) {
	r.ID = ""
	r.Imp = r.Imp[:0]
	r.Site.ID = ""
	r.Site.Domain = ""
	r.User.ID = ""
}

// HandleBid thay thế cho hàm BidHandler cũ
func (h *BidHandler) HandleBid(ctx *fasthttp.RequestCtx) {
	if !ctx.IsPost() {
		ctx.SetStatusCode(fasthttp.StatusMethodNotAllowed)
		return
	}

	req := requestPool.Get().(*domain.BidRequest)
	defer func() {
		resetRequest(req)
		requestPool.Put(req)
	}()

	body := ctx.PostBody()
	if err := json.Unmarshal(body, req); err != nil {
		ctx.SetStatusCode(fasthttp.StatusBadRequest)
		return
	}

	// GỌI ENGINE XỬ LÝ CONCURRENCY SONG SONG Ở ĐÂY
	res, err := h.engine.Bid(ctx, req)
	if err != nil {
		ctx.SetStatusCode(fasthttp.StatusInternalServerError)
		return
	}

	ctx.SetContentType("application/json")
	if err := json.NewEncoder(ctx).Encode(res); err != nil {
		ctx.SetStatusCode(fasthttp.StatusInternalServerError)
		return
	}
}
