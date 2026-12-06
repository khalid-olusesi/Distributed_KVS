package clusters

import (
	"context"
	"net"
	"net/http"
	"sync/atomic"
	"time"
)

type TrafficStats struct {
	heartbeatSent     atomic.Int64
	heartbeatReceived atomic.Int64

	replicationSent     atomic.Int64
	replicationReceived atomic.Int64

	forwardingSent     atomic.Int64
	forwardingReceived atomic.Int64
}

type TrafficSnapshot struct {
	HeartbeatSent       int64
	HeartbeatReceived   int64
	ReplicationSent     int64
	ReplicationReceived int64
	ForwardingSent      int64
	ForwardingReceived  int64
}

type TrafficType int

const (
	HeartbeatTraffic TrafficType = iota
	ReplicationTraffic
	ForwardingTraffic
)

type measuredConn struct {
	net.Conn
	onRead  func(int64)
	onWrite func(int64)
}

func (c *measuredConn) Read(b []byte) (int, error) {
	n, err := c.Conn.Read(b)

	if n > 0 {
		c.onRead(int64(n))
	}

	return n, err
}

func (c *measuredConn) Write(b []byte) (int, error) {
	n, err := c.Conn.Write(b)

	if n > 0 {
		c.onWrite(int64(n))
	}

	return n, err
}

func (t *TrafficStats) AddHeartbeatSent(bytes int64) {
	t.heartbeatSent.Add(bytes)
}

func (t *TrafficStats) AddHeartbeatReceived(bytes int64) {
	t.heartbeatReceived.Add(bytes)
}

func (t *TrafficStats) AddReplicationSent(bytes int64) {
	t.replicationSent.Add(bytes)
}

func (t *TrafficStats) AddReplicationReceived(bytes int64) {
	t.replicationReceived.Add(bytes)
}

func (t *TrafficStats) AddForwardingSent(bytes int64) {
	t.forwardingSent.Add(bytes)
}

func (t *TrafficStats) AddForwardingReceived(bytes int64) {
	t.forwardingReceived.Add(bytes)
}

func (t TrafficSnapshot) TotalHeartbeat() int64 {
	return t.HeartbeatSent + t.HeartbeatReceived
}

func (t TrafficSnapshot) TotalReplication() int64 {
	return t.ReplicationSent + t.ReplicationReceived
}

func (t TrafficSnapshot) TotalForwarding() int64 {
	return t.ForwardingSent + t.ForwardingReceived
}

func (t TrafficSnapshot) TotalTraffic() int64 {
	return t.TotalHeartbeat() +
		t.TotalReplication() +
		t.TotalForwarding()
}

func (t TrafficSnapshot) HeartbeatOverhead() float64 {
	total := t.TotalTraffic()

	if total == 0 {
		return 0
	}

	return float64(t.TotalHeartbeat()) / float64(total) * 100
}

func (t *TrafficStats) Snapshot() TrafficSnapshot {
	return TrafficSnapshot{
		HeartbeatSent:       t.heartbeatSent.Load(),
		HeartbeatReceived:   t.heartbeatReceived.Load(),
		ReplicationSent:     t.replicationSent.Load(),
		ReplicationReceived: t.replicationReceived.Load(),
		ForwardingSent:      t.forwardingSent.Load(),
		ForwardingReceived:  t.forwardingReceived.Load(),
	}
}

func NewMeasuredHTTPClient(
	stats *TrafficStats,
	trafficType TrafficType,
	timeout time.Duration,
) *http.Client {

	var onRead func(int64)
	var onWrite func(int64)

	switch trafficType {
	case HeartbeatTraffic:
		onRead = stats.AddHeartbeatReceived
		onWrite = stats.AddHeartbeatSent

	case ReplicationTraffic:
		onRead = stats.AddReplicationReceived
		onWrite = stats.AddReplicationSent

	case ForwardingTraffic:
		onRead = stats.AddForwardingReceived
		onWrite = stats.AddForwardingSent
	}

	transport := &http.Transport{
		DialContext: func(
			ctx context.Context,
			network string,
			address string,
		) (net.Conn, error) {

			conn, err := (&net.Dialer{}).DialContext(
				ctx,
				network,
				address,
			)

			if err != nil {
				return nil, err
			}

			return &measuredConn{
				Conn:    conn,
				onRead:  onRead,
				onWrite: onWrite,
			}, nil
		},
	}

	return &http.Client{
		Transport: transport,
		Timeout:   timeout,
	}
}
