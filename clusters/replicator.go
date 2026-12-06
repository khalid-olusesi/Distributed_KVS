package clusters

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"sync"
	"time"
)

type ReplicationRequest struct {
	Operation string `json:"operation"`
	Key       string `json:"key"`
	Value     string `json:"value"`
}

type Replicator struct {
	client *http.Client
}

func NewReplicator(stats *TrafficStats) *Replicator {
	return &Replicator{
		client: NewMeasuredHTTPClient(
			stats,
			ReplicationTraffic,
			2*time.Second,
		),
	}
}
func (r *Replicator) Replicate(
	nodes []Node,
	req ReplicationRequest,
) (time.Duration, error) {

	if len(nodes) == 0 {
		return 0, fmt.Errorf("no replica nodes provided")
	}

	body, err := json.Marshal(req)
	if err != nil {
		return 0, err
	}

	start := time.Now()

	var wg sync.WaitGroup
	errChan := make(chan error, len(nodes))

	for _, node := range nodes {
		wg.Add(1)

		go func(node Node) {
			defer wg.Done()

			requestStart := time.Now()

			ctx, cancel := context.WithTimeout(
				context.Background(),
				50*time.Millisecond,
			)
			defer cancel()

			url := fmt.Sprintf(
				"%s/internal/replicate",
				node.Address,
			)

			httpReq, err := http.NewRequestWithContext(
				ctx,
				http.MethodPost,
				url,
				bytes.NewReader(body),
			)

			if err != nil {
				errChan <- fmt.Errorf(
					"creating request for %s: %w",
					node.ID,
					err,
				)
				return
			}

			httpReq.Header.Set("Content-Type", "application/json")

			resp, err := r.client.Do(httpReq)

			if err != nil {
				errChan <- fmt.Errorf(
					"replication to %s failed: %w",
					node.ID,
					err,
				)
				return
			}

			defer resp.Body.Close()

			if resp.StatusCode < 200 || resp.StatusCode >= 300 {
				errChan <- fmt.Errorf(
					"replication to %s returned status %d",
					node.ID,
					resp.StatusCode,
				)
				return
			}

			elapsed := time.Since(requestStart)

			log.Printf(
				"Replica %s acknowledged in %d ns",
				node.ID,
				elapsed.Nanoseconds(),
			)
		}(node)
	}

	wg.Wait()
	close(errChan)

	elapsed := time.Since(start)

	for err := range errChan {
		if err != nil {
			return elapsed, err
		}
	}

	return elapsed, nil
}
