package controller

import (
	"distributedkvs/clusters"
	"encoding/json"
	"net/http"
)

type ClusterController struct {
	cluster      *clusters.Cluster
	trafficStats *clusters.TrafficStats
}

func NewClusterController(
	cluster *clusters.Cluster,
	stats *clusters.TrafficStats,
) *ClusterController {
	return &ClusterController{
		cluster:      cluster,
		trafficStats: stats,
	}
}

type FailureVoteRequest struct {
	NodeID  string `json:"node_id"`
	VoterID string `json:"voter_id"`
}

func (c *ClusterController) Heartbeat(
	w http.ResponseWriter,
	r *http.Request,
) {
	w.WriteHeader(http.StatusNoContent)
}

func (c *ClusterController) RecordFailureVote(
	w http.ResponseWriter,
	r *http.Request,
) {
	var vote FailureVoteRequest

	if err := json.NewDecoder(r.Body).Decode(&vote); err != nil {
		http.Error(w, "invalid vote payload", http.StatusBadRequest)
		return
	}

	accepted := c.cluster.RecordFailureVote(
		vote.NodeID,
		vote.VoterID,
	)

	if !accepted {
		http.Error(w, "vote rejected", http.StatusConflict)
		return
	}

	w.WriteHeader(http.StatusNoContent)
}
func (c *ClusterController) TrafficStats(
	w http.ResponseWriter,
	r *http.Request,
) {
	snapshot := c.trafficStats.Snapshot()

	w.Header().Set("Content-Type", "application/json")

	if err := json.NewEncoder(w).Encode(map[string]interface{}{
		"heartbeat_sent":       snapshot.HeartbeatSent,
		"heartbeat_received":   snapshot.HeartbeatReceived,
		"replication_sent":     snapshot.ReplicationSent,
		"replication_received": snapshot.ReplicationReceived,
		"forwarding_sent":      snapshot.ForwardingSent,
		"forwarding_received":  snapshot.ForwardingReceived,
		"total_traffic":        snapshot.TotalTraffic(),
		"heartbeat_overhead":   snapshot.HeartbeatOverhead(),
	}); err != nil {
		http.Error(w, "failed to encode traffic statistics",
			http.StatusInternalServerError)
	}
}
