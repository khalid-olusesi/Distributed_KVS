package main

import (
	"context"
	"distributedkvs/clusters"
	"distributedkvs/controller"
	"distributedkvs/initializers"
	"distributedkvs/routes"
	"distributedkvs/store"
	"log"
	"net/http"
	"time"
)

func main() {
	config := initializers.LoadEnv()

	s := store.NewStore()

	localNode := clusters.Node{
		ID:      config.NodeID,
		Address: config.Address,
	}

	cluster, err := clusters.NewCluster(
		localNode,
		config.Peers,
		100,
	)
	if err != nil {
		log.Fatal("failed to initialize cluster:", err)
	}

	trafficStats := &clusters.TrafficStats{}

	replicator := clusters.NewReplicator(trafficStats)

	kvController := controller.NewKVController(
		s,
		replicator,
		cluster,
		trafficStats,
	)

	clusterController := controller.NewClusterController(cluster, trafficStats)

	mux := routes.KvRoute(
		kvController,
		clusterController,
	)

	heartbeatMonitor := clusters.NewHeartbeatMonitor(
		config.Peers,
		time.Second,
		500*time.Millisecond,
		3,
		trafficStats,
	)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	heartbeatMonitor.Start(ctx, func(peer clusters.Node, alive bool) {
		if alive {
			log.Printf("Node %s is reachable again", peer.ID)

			if !cluster.SetNodeActive(peer.ID, true) {
				log.Printf("Failed to restore node %s to hash ring", peer.ID)
			}

			return
		}

		log.Printf("Node %s is suspected unavailable", peer.ID)

		if !cluster.SetNodeActive(peer.ID, false) {
			log.Printf("Failed to remove node %s from hash ring", peer.ID)
			return
		}

		log.Printf("Node %s removed from hash ring", peer.ID)
	})

	log.Println("server running on port:", config.Port)

	if err := http.ListenAndServe(":"+config.Port, mux); err != nil {
		log.Fatal(err)
	}
}
