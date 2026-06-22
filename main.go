package main

import (
	"net/http"
	"os"
	"strconv"
	"sync"
	"time"
)

type queue struct {
	messages []string
	waiters  []chan string
}

type broker struct {
	mu     sync.Mutex
	queues map[string]*queue
}

func new_broker() *broker {
	return &broker{queues: make(map[string]*queue)}
}

func (b *broker) get_queue(name string) *queue {
	q := b.queues[name]
	if q == nil {
		q = &queue{}
		b.queues[name] = q
	}
	return q
}

func (b *broker) put(name, message string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	q := b.get_queue(name)
	if len(q.waiters) > 0 {
		waiter := q.waiters[0]
		q.waiters = q.waiters[1:]
		waiter <- message
		return
	}
	q.messages = append(q.messages, message)
}

func (b *broker) get(name string, timeout time.Duration) (string, bool) {
	b.mu.Lock()
	q := b.get_queue(name)
	if len(q.messages) > 0 {
		message := q.messages[0]
		q.messages = q.messages[1:]
		b.mu.Unlock()
		return message, true
	}
	if timeout <= 0 {
		b.mu.Unlock()
		return "", false
	}
	waiter := make(chan string, 1)
	q.waiters = append(q.waiters, waiter)
	b.mu.Unlock()

	select {
	case message := <-waiter:
		return message, true
	case <-time.After(timeout):
		b.mu.Lock()
		for i, w := range q.waiters {
			if w == waiter {
				q.waiters = append(q.waiters[:i], q.waiters[i+1:]...)
				b.mu.Unlock()
				return "", false
			}
		}

		b.mu.Unlock()
		return <-waiter, true
	}
}

func (b *broker) serve_http(w http.ResponseWriter, r *http.Request) {
	name := r.URL.Path[1:]
	switch r.Method {
	case http.MethodPut:
		message := r.URL.Query().Get("v")
		if message == "" {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		b.put(name, message)
	case http.MethodGet:
		var timeout time.Duration
		if t := r.URL.Query().Get("timeout"); t != "" {
			seconds, err := strconv.Atoi(t)
			if err != nil {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			timeout = time.Duration(seconds) * time.Second
		}
		message, ok := b.get(name, timeout)
		if !ok {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.Write([]byte(message))
	default:
		w.WriteHeader(http.StatusMethodNotAllowed)
	}
}

func main() {
	if len(os.Args) < 2 {
		os.Exit(1)
	}
	port := os.Args[1]
	b := new_broker()
	http.HandleFunc("/", b.serve_http)
	if err := http.ListenAndServe(":"+port, nil); err != nil {
		os.Exit(1)
	}
}
