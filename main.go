package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"math/rand"
	"net/http"
	"sync"
	"time"
)

// Event struct
type Event struct {
	ServiceID string `json:"service_id"`
	Type      string `json:"type"`
	Timestamp int64  `json:"timestamp"` // UnixNano
}

// Configurable parameters
var (
	endpoint      = flag.String("endpoint", "http://localhost:8080/event", "URL to send events to")
	concurrency   = flag.Int("concurrency", 5, "Number of concurrent workers")
	rate          = flag.Int("rate", 1, "Events per second per worker")
	errorRate     = flag.Float64("error-rate", 5, "Percentage of events that are malformed")
	duration      = flag.Int("duration", 600, "Duration to run in seconds")
	smallDeltaNS  = flag.Int64("small-delta", 1e9, "Max small timestamp delta in ns (+/-)")
	largeDeltaNS  = flag.Int64("large-delta", 1e12, "Max large timestamp delta in ns (+/-)")
	smallDeltaPct = flag.Float64("small-delta-pct", 20, "Percentage of events with small timestamp delta")
	largeDeltaPct = flag.Float64("large-delta-pct", 5, "Percentage of events with large timestamp delta")
)

// Example services and event types
var serviceIDs = []string{"svc1", "svc2", "svc3", "svc4", "svc5", "svc6", "svc7", "svc8", "svc9", "svc10"}
var eventTypes = []string{"A", "B", "C", "D", "E"}

// pickRandom returns a random element from a slice
func pickRandom(slice []string) string {
	return slice[rand.Intn(len(slice))]
}

// sendEvent marshals and posts event to the endpoint
func sendEvent(evt Event) {
	data, _ := json.Marshal(evt)
	http.Post(*endpoint, "application/json", bytes.NewBuffer(data))
}

// sendMalformedEvent posts a deliberately malformed payload
func sendMalformedEvent() {
	data := []byte(`{"bad":"payload"}`)
	http.Post(*endpoint, "application/json", bytes.NewBuffer(data))
}

// maybeAdjustTimestamp applies random deltas
func maybeAdjustTimestamp(ts int64) int64 {
	r := rand.Float64() * 100
	if r < *largeDeltaPct {
		// large delta: anywhere +/- largeDeltaNS
		delta := rand.Int63n(*largeDeltaNS*2) - *largeDeltaNS
		return ts + delta
	}
	if r < (*largeDeltaPct + *smallDeltaPct) {
		// small delta: +/- smallDeltaNS
		delta := rand.Int63n(*smallDeltaNS*2) - *smallDeltaNS
		return ts + delta
	}
	return ts
}

func worker(id int, wg *sync.WaitGroup, stop <-chan struct{}) {
	defer wg.Done()
	ticker := time.NewTicker(time.Second / time.Duration(*rate))
	defer ticker.Stop()

	for {
		select {
		case <-stop:
			return
		case <-ticker.C:
			evt := Event{
				ServiceID: pickRandom(serviceIDs),
				Type:      pickRandom(eventTypes),
				Timestamp: maybeAdjustTimestamp(time.Now().UnixNano()),
			}

			if rand.Float64()*100 < *errorRate {
				sendMalformedEvent()
			} else {
				sendEvent(evt)
			}
		}
	}
}

func main() {
	flag.Parse()
	rand.Seed(time.Now().UnixNano())

	stop := make(chan struct{})
	var wg sync.WaitGroup

	for i := 0; i < *concurrency; i++ {
		wg.Add(1)
		go worker(i, &wg, stop)
	}

	// Run for duration
	time.Sleep(time.Duration(*duration) * time.Second)
	close(stop)
	wg.Wait()

	fmt.Println("Event generation complete")
}
