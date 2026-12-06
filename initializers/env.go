package initializers

import (
	"distributedkvs/clusters"
	"os"
	"strings"

	"github.com/joho/godotenv"
)

type Config struct {
	NodeID  string
	Address string
	Port    string
	Peers   []clusters.Node
}

func LoadEnv() Config {
	if err := godotenv.Load(); err != nil {
		panic("error loading the env file")
	}

	var peers []clusters.Node

	peerValues := strings.Split(os.Getenv("PEERS"), ",")

	for _, peer := range peerValues {
		parts := strings.SplitN(strings.TrimSpace(peer), "=", 2)

		if len(parts) != 2 || parts[0] == "" || parts[1] == "" {
			continue
		}

		peers = append(peers, clusters.Node{
			ID:      parts[0],
			Address: parts[1],
		})
	}

	port := os.Getenv("PORT")

	return Config{
		NodeID:  os.Getenv("NODE_ID"),
		Address: os.Getenv("ADDRESS"),
		Port:    port,
		Peers:   peers,
	}
}
