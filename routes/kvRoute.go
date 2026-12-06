package routes

import (
	"distributedkvs/controller"
	"net/http"
)

func KvRoute(
	kvController *controller.KVController,
	clusterController *controller.ClusterController,
) *http.ServeMux {
	mux := http.NewServeMux()

	mux.HandleFunc("PUT /kv/{key}", kvController.SetValue)
	mux.HandleFunc("GET /kv/{key}", kvController.GetValue)
	mux.HandleFunc("DELETE /kv/{key}", kvController.DeleteValue)
	mux.HandleFunc("POST /internal/replicate", kvController.Replicate)
	mux.HandleFunc("GET /internal/traffic", clusterController.TrafficStats)
	mux.HandleFunc("GET /internal/heartbeat", clusterController.Heartbeat)
	mux.HandleFunc(
		"POST /internal/failure-vote",
		clusterController.RecordFailureVote,
	)

	return mux
}
