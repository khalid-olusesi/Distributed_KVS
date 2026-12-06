package clusters

import (
	"context"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

type HeartbeatMonitor struct {
	peers            []Node
	client           *http.Client
	interval         time.Duration
	timeout          time.Duration
	failureThreshold int
	mu               sync.Mutex
	missed           map[string]int
	unavailable      map[string]bool
	sentBytes        int64
	receivedBytes    int64
}

func NewHeartbeatMonitor(
	peers []Node,
	interval time.Duration,
	timeout time.Duration,
	failureThreshold int,
	stats *TrafficStats,
) *HeartbeatMonitor {
	return &HeartbeatMonitor{
		peers: peers,
		client: NewMeasuredHTTPClient(
			stats,
			HeartbeatTraffic,
			timeout,
		),
		interval:         interval,
		timeout:          timeout,
		failureThreshold: failureThreshold,
		missed:           make(map[string]int),
		unavailable:      make(map[string]bool),
	}
}

func (h *HeartbeatMonitor) Start(
	ctx context.Context,
	onStateChange func(Node, bool),
) {
	go h.run(ctx, onStateChange)
}

func (h *HeartbeatMonitor) run(
	ctx context.Context,
	onStateChange func(Node, bool),
) {
	ticker := time.NewTicker(h.interval)
	defer ticker.Stop()

	h.checkPeers(ctx, onStateChange)

	for {
		select {
		case <-ctx.Done():
			return

		case <-ticker.C:
			h.checkPeers(ctx, onStateChange)
		}
	}
}

func (h *HeartbeatMonitor) checkPeers(
	ctx context.Context,
	onStateChange func(Node, bool),
) {
	var wg sync.WaitGroup

	for _, peer := range h.peers {
		wg.Add(1)

		go func(peer Node) {
			defer wg.Done()

			alive := h.checkPeer(ctx, peer)

			h.mu.Lock()
			defer h.mu.Unlock()

			if alive {
				h.missed[peer.ID] = 0

				if h.unavailable[peer.ID] {
					h.unavailable[peer.ID] = false

					if onStateChange != nil {
						onStateChange(peer, true)
					}
				}

				return
			}

			h.missed[peer.ID]++

			if h.missed[peer.ID] >= h.failureThreshold &&
				!h.unavailable[peer.ID] {

				h.unavailable[peer.ID] = true

				if onStateChange != nil {
					onStateChange(peer, false)
				}
			}
		}(peer)
	}

	wg.Wait()
}

func (h *HeartbeatMonitor) checkPeer(
	parent context.Context,
	peer Node,
) bool {
	ctx, cancel := context.WithTimeout(parent, h.timeout)
	defer cancel()

	url := strings.TrimRight(peer.Address, "/") +
		"/internal/heartbeat"

	req, err := http.NewRequestWithContext(
		ctx,
		http.MethodGet,
		url,
		nil,
	)
	if err != nil {
		return false
	}

	atomic.AddInt64(&h.sentBytes, int64(len("GET "+req.URL.RequestURI()+" HTTP/1.1\r\nHost: "+req.URL.Host+"\r\n\r\n")))
	resp, err := h.client.Do(req)
	if err != nil {
		return false
	}
	defer resp.Body.Close()
	atomic.AddInt64(&h.receivedBytes, resp.ContentLength)

	return resp.StatusCode >= 200 && resp.StatusCode < 300
}
