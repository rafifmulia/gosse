package main

import (
	"fmt"
	"log"
	"net/http"
	"sync"
	"time"
)

func MuxServer() {
	mux := http.NewServeMux()
	muxRouter(mux)
	server := http.Server{
		Addr:    "127.0.0.1:3000",
		Handler: mux,
	}
	log.Println("Listening on", server.Addr)
	err := server.ListenAndServe()
	if err != nil {
		panic(err)
	}
}

func muxRouter(mux *http.ServeMux) {
	var (
		events []string      = make([]string, 0, 100)
		mu     *sync.Mutex   = &sync.Mutex{}
		rwmu   *sync.RWMutex = &sync.RWMutex{}
	)
	rwmu.RLock()
	mux.HandleFunc("/sse", func(w http.ResponseWriter, r *http.Request) {
		// Indicates SSE
		w.Header().Set("Content-Type", "text/event-stream")
		w.Header().Set("Cache-Control", "no-cache")
		w.Header().Set("Connection:", "keep-alive")
		w.Header().Set("Transfer-Encoding", "chunked")
		// CORS
		w.Header().Set("Access-Control-Allow-Origin", "*") // Why not in OPTIONS method? Sometimes browser doesn't read CORS from method OPTIONS.
		flusher, ok := w.(http.Flusher)
		if !ok {
			w.Header().Set("Content-Type", "text/plain")
			w.WriteHeader(500)
			w.Write([]byte("Streaming not supported\n"))
		}
		// Send 200 + send initial event to establish sse.
		w.WriteHeader(200)
		log.Println("Last-Event-Id:", r.Header.Get("Last-Event-Id"))
		fmt.Fprintf(w, "id: my_unique_id\nretry: 5000\n\n") // This is optional for establishing EventStream.
		flusher.Flush()
		for {
			select {
			case <-r.Context().Done():
				log.Println("Closed connection because", r.Context().Err())
				return
			case <-time.After(10 * time.Second):
				if len(events) > 1 {
					mu.Lock()
					// Event id inherited from the last event id, but not for event type.
					// Event type by default will use `message` if not specified.
					fmt.Fprintf(w, "event: messaging\ndata: %s.\ndata: %s\n\n", events[0], events[1]) // Try to send mutiple message on the same event.
					flusher.Flush()
					events = events[2:] // FIFO
					mu.Unlock()
					log.Println("Sent non empty message.")
				}
			}
		}
	})
	mux.HandleFunc("/publish", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "POST" {
			w.Header().Set("Content-Type", "text/plain")
			w.WriteHeader(404)
			w.Write([]byte("not found\n"))
			return
		}
		mu.Lock()
		defer mu.Unlock()
		err := r.ParseForm()
		if err != nil {
			panic(err)
		}
		if msg := r.PostFormValue("message"); msg != "" {
			log.Println("Published non empty message.")
			events = append(events, r.PostFormValue("message"))
		}
		w.Header().Set("Content-Type", "text/plain")
		w.WriteHeader(200)
		w.Write([]byte("success\n"))
	})
}
