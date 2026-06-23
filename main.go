package main

import (
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

type queue struct {
	mu      sync.Mutex
	msgs    []string
	waiters []*waiter
}

type waiter struct {
	ch   chan string
	dead int32
}

type broker struct {
	mu     sync.Mutex
	queues map[string]*queue
}

func (b *broker) q(name string) *queue {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.queues == nil {
		b.queues = make(map[string]*queue)
	}
	if q, ok := b.queues[name]; ok {
		return q
	}
	q := &queue{}
	b.queues[name] = q
	return q
}

func (q *queue) put(msg string) {
	q.mu.Lock()
	defer q.mu.Unlock()
	for len(q.waiters) > 0 {
		w := q.waiters[0]
		q.waiters = q.waiters[1:]
		if atomic.LoadInt32(&w.dead) != 0 {
			continue
		}
		select {
		case w.ch <- msg:
			return
		default:
			if atomic.LoadInt32(&w.dead) != 0 {
				continue
			}
		}
	}
	q.msgs = append(q.msgs, msg)
}

func (q *queue) get(timeout time.Duration) (string, bool) {
	q.mu.Lock()
	if len(q.msgs) > 0 {
		msg := q.msgs[0]
		q.msgs = q.msgs[1:]
		q.mu.Unlock()
		return msg, true
	}
	if timeout <= 0 {
		q.mu.Unlock()
		return "", false
	}
	w := &waiter{ch: make(chan string, 1)}
	q.waiters = append(q.waiters, w)
	q.mu.Unlock()

	timer := time.NewTimer(timeout)
	defer timer.Stop()

	select {
	case msg := <-w.ch:
		return msg, true
	case <-timer.C:
		q.mu.Lock()
		for i, wt := range q.waiters {
			if wt == w {
				q.waiters = append(q.waiters[:i], q.waiters[i+1:]...)
				break
			}
		}
		atomic.StoreInt32(&w.dead, 1)
		q.mu.Unlock()
		select {
		case msg := <-w.ch:
			return msg, true
		default:
			return "", false
		}
	}
}

func main() {
	if len(os.Args) < 2 {
		os.Exit(1)
	}
	b := &broker{}
	http.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		name := strings.TrimPrefix(r.URL.Path, "/")
		if name == "" {
			http.NotFound(w, r)
			return
		}
		switch r.Method {
		case http.MethodPut:
			v := r.URL.Query().Get("v")
			if v == "" {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			b.q(name).put(v)
			w.WriteHeader(http.StatusOK)
		case http.MethodGet:
			var timeout time.Duration
			if s := r.URL.Query().Get("timeout"); s != "" {
				n, err := strconv.Atoi(s)
				if err != nil || n < 0 {
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				timeout = time.Duration(n) * time.Second
			}
			if msg, ok := b.q(name).get(timeout); ok {
				w.WriteHeader(http.StatusOK)
				w.Write([]byte(msg))
			} else {
				w.WriteHeader(http.StatusNotFound)
			}
		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	})
	http.ListenAndServe(":"+os.Args[1], nil)
}
