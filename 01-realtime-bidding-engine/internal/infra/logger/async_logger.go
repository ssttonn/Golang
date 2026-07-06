package logger

import "log"

type BidLogEvent struct {
	RequestID string
	WinBidID  string
	Price     float64
	LatencyMs int64
}

type AsyncLogger struct {
	logChan chan BidLogEvent
}

func NewAsyncLogger(bufferSize int) *AsyncLogger {
	logger := &AsyncLogger{
		logChan: make(chan BidLogEvent, bufferSize),
	}

	go logger.startWorker()

	return logger
}

func (l *AsyncLogger) Log(event BidLogEvent) {
	select {
	case l.logChan <- event:
	default:
	}
}

func (l *AsyncLogger) startWorker() {
	for event := range l.logChan {
		log.Printf("[ASYNC LOG] ReqID: %s | Thắng thầu: %s | Giá: $%.2f | Trễ: %d ms",
			event.RequestID, event.WinBidID, event.Price, event.LatencyMs)
	}
}
