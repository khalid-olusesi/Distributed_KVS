package controller

import (
	"bytes"
	"distributedkvs/clusters"
	"distributedkvs/store"
	"encoding/json"
	"io"
	"log"
	"net/http"
	"net/url"
	"strings"
	"time"
)

type KVController struct {
	store      *store.Store
	replicator *clusters.Replicator
	cluster    *clusters.Cluster
	httpClient *http.Client
}

func NewKVController(
	s *store.Store,
	r *clusters.Replicator,
	cl *clusters.Cluster,
	stats *clusters.TrafficStats,
) *KVController {
	return &KVController{
		store:      s,
		replicator: r,
		cluster:    cl,
		httpClient: clusters.NewMeasuredHTTPClient(
			stats,
			clusters.ForwardingTraffic,
			3*time.Second,
		),
	}
}

func (c *KVController) forwardRequest(
	w http.ResponseWriter,
	r *http.Request,
	primary clusters.Node,
	key string,
	body []byte,
) {
	targetURL := strings.TrimRight(primary.Address, "/") +
		"/kv/" + url.PathEscape(key)

	req, err := http.NewRequestWithContext(
		r.Context(),
		r.Method,
		targetURL,
		bytes.NewReader(body),
	)

	if err != nil {
		http.Error(w, "failed to create forwarding request",
			http.StatusInternalServerError)
		return
	}

	req.Header.Set("Content-Type", "application/json")

	resp, err := c.httpClient.Do(req)

	if err != nil {
		http.Error(w, "primary node unavailable",
			http.StatusServiceUnavailable)
		return
	}

	defer resp.Body.Close()

	for key, values := range resp.Header {
		for _, value := range values {
			w.Header().Add(key, value)
		}
	}

	w.WriteHeader(resp.StatusCode)

	_, err = io.Copy(w, resp.Body)

	if err != nil {
		log.Println("error forwarding response:", err)
	}
}

type SetValueRequest struct {
	Value string `json:"value"`
}

func (c *KVController) SetValue(w http.ResponseWriter, r *http.Request) {
	key := r.PathValue("key")

	if key == "" {
		http.Error(w, "key cannot be empty", http.StatusBadRequest)
		return
	}

	body, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, "failed to read request body", http.StatusBadRequest)
		return
	}

	var req SetValueRequest

	if err := json.Unmarshal(body, &req); err != nil {
		http.Error(w, "invalid body request", http.StatusBadRequest)
		return
	}

	// Identify the primary node.
	primary, exists := c.cluster.GetNode(key)

	if !exists {
		http.Error(w, "no primary node available", http.StatusServiceUnavailable)
		return
	}

	localNode := c.cluster.LocalNode()

	// Forward the request if another node owns the key.
	if primary.ID != localNode.ID {
		c.forwardRequest(w, r, primary, key, body)
		return
	}

	// This node is the primary.
	c.store.SetStore(key, req.Value)

	// Select the primary and its replicas.
	nodes := c.cluster.GetNodesForKey(key, 3)

	if len(nodes) > 1 {
		replicas := nodes[1:]

		go func(value string) {
			elapsed, err := c.replicator.Replicate(
				replicas,
				clusters.ReplicationRequest{
					Operation: "set",
					Key:       key,
					Value:     value,
				},
			)

			if err != nil {
				log.Println("replication error:", err)
				return
			}

			log.Printf("Replication completed in %v", elapsed)
		}(req.Value)
	}

	w.WriteHeader(http.StatusCreated)
}

func (c *KVController) GetValue(w http.ResponseWriter, r *http.Request) {
	key := r.PathValue("key")

	if key == "" {
		http.Error(w, "key cannot be empty", http.StatusBadRequest)
		return
	}

	// Identify the primary node.
	primary, exists := c.cluster.GetNode(key)

	if !exists {
		http.Error(w, "no primary node available", http.StatusServiceUnavailable)
		return
	}

	localNode := c.cluster.LocalNode()

	// Forward the request if another node owns the key.
	if primary.ID != localNode.ID {
		c.forwardRequest(w, r, primary, key, nil)
		return
	}

	// Read from the primary's local store.
	value, exists := c.store.GetStore(key)

	if !exists {
		http.Error(w, "key does not exist", http.StatusNotFound)
		return
	}

	w.Header().Set("Content-Type", "application/json")

	response := map[string]string{
		"key":   key,
		"value": value,
	}

	if err := json.NewEncoder(w).Encode(response); err != nil {
		log.Println("failed to encode response:", err)
	}
}
func (c *KVController) DeleteValue(w http.ResponseWriter, r *http.Request) {
	key := r.PathValue("key")

	if key == "" {
		http.Error(w, "key cannot be empty", http.StatusBadRequest)
		return
	}

	primary, exists := c.cluster.GetNode(key)

	if !exists {
		http.Error(w, "no primary node available", http.StatusServiceUnavailable)
		return
	}

	localNode := c.cluster.LocalNode()

	if primary.ID != localNode.ID {
		c.forwardRequest(w, r, primary, key, nil)
		return
	}

	_, exists = c.store.GetStore(key)

	if !exists {
		http.Error(w, "key does not exist", http.StatusNotFound)
		return
	}

	c.store.DeleteStore(key)

	nodes := c.cluster.GetNodesForKey(key, 3)

	if len(nodes) > 1 {
		replicas := nodes[1:]

		go func() {
			elapsed, err := c.replicator.Replicate(
				replicas,
				clusters.ReplicationRequest{
					Operation: "delete",
					Key:       key,
				},
			)

			if err != nil {
				log.Println("replication error:", err)
				return
			}

			log.Printf("Replication completed in %v", elapsed)
		}()
	}

	w.WriteHeader(http.StatusNoContent)
}

type ReplicationRequest struct {
	Operation string `json:"operation"`
	Key       string `json:"key"`
	Value     string `json:"value"`
}

func (c *KVController) Replicate(w http.ResponseWriter, r *http.Request) {
	var req ReplicationRequest

	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "invalid replication request", http.StatusBadRequest)
		return
	}

	if req.Key == "" {
		http.Error(w, "key cannot be empty", http.StatusBadRequest)
		return
	}

	switch req.Operation {
	case "set":
		c.store.SetStore(req.Key, req.Value)

	case "delete":
		c.store.DeleteStore(req.Key)

	default:
		http.Error(w, "unsupported operation", http.StatusBadRequest)
		return
	}

	w.WriteHeader(http.StatusNoContent)
}
