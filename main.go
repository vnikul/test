package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"net/http"
	"strconv"
	"sync"
	"time"
)

type Queue struct {
	mu      sync.Mutex
	queue   []string
	waiting []chan string
}

func NewQueue() *Queue {
	return &Queue{
		queue:   make([]string, 0),
		waiting: make([]chan string, 0),
	}
}

func (q *Queue) Add(msg string) {
	q.mu.Lock()

	if len(q.waiting) > 0 {
		ch := q.waiting[0]
		q.waiting = q.waiting[1:]

		q.mu.Unlock()

		ch <- msg
		return
	}

	q.queue = append(q.queue, msg)
	q.mu.Unlock()
}

func (q *Queue) Get() (string, bool) {
	q.mu.Lock()
	defer q.mu.Unlock()

	if len(q.queue) == 0 {
		return "", false
	}

	msg := q.queue[0]
	q.queue = q.queue[1:]

	return msg, true
}

func (q *Queue) removeWaiter(target chan string) {
	q.mu.Lock()
	defer q.mu.Unlock()

	for i, ch := range q.waiting {
		if ch == target {
			q.waiting = append(q.waiting[:i], q.waiting[i+1:]...)
			return
		}
	}
}

func (q *Queue) WaitForMessage(ctx context.Context, timeout time.Duration) (string, bool) {
	if msg, ok := q.Get(); ok {
		return msg, true
	}

	ch := make(chan string, 1)

	q.mu.Lock()
	q.waiting = append(q.waiting, ch)
	q.mu.Unlock()

	timer := time.NewTimer(timeout)
	defer timer.Stop()

	select {
	case msg := <-ch:
		return msg, true

	case <-timer.C:
		q.removeWaiter(ch)
		return "", false

	case <-ctx.Done():
		q.removeWaiter(ch)
		return "", false
	}
}

type Server struct {
	queue *Queue
}

func NewServer() *Server {
	return &Server{
		queue: NewQueue(),
	}
}

func (s *Server) queueHandler(w http.ResponseWriter, r *http.Request) {
	switch r.Method {

	case http.MethodPut:
		msg := r.URL.Query().Get("v")
		if msg == "" {
			http.Error(w, "missing query parameter v", http.StatusBadRequest)
			return
		}

		s.queue.Add(msg)
		w.WriteHeader(http.StatusOK)

	case http.MethodGet:
		timeoutStr := r.URL.Query().Get("timeout")

		if timeoutStr == "" {
			msg, ok := s.queue.Get()
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}

			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(msg))
			return
		}

		seconds, err := strconv.Atoi(timeoutStr)
		if err != nil || seconds < 0 {
			w.WriteHeader(http.StatusBadRequest)
			return
		}

		msg, ok := s.queue.WaitForMessage(
			r.Context(),
			time.Duration(seconds)*time.Second,
		)

		if !ok {
			w.WriteHeader(http.StatusNotFound)
			return
		}

		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(msg))

	default:
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	}
}

func main() {
	port := flag.String("port", "8080", "server port")
	flag.Parse()

	server := NewServer()

	http.HandleFunc("/queue", server.queueHandler)

	addr := fmt.Sprintf(":%s", *port)

	fmt.Println("Starting server on", addr)

	if err := http.ListenAndServe(addr, nil); err != nil {
		log.Fatal(err)
	}
}
