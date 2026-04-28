package main

import (
	"errors"
	"flag"
	"fmt"
	"net/http"
	"strconv"
	"sync"
	"time"
)

type Queue struct {
	messages []string
	waiters  []chan string
}

type Broker struct {
	queues map[string]*Queue
	mu     sync.Mutex
}

func (b *Broker) queueHandler(w http.ResponseWriter, r *http.Request) {
	key := r.URL.Path

	switch r.Method {
	case http.MethodGet:
		b.mu.Lock()

		q := b.queues[key]
		if q != nil && len(q.messages) > 0 {
			msg := q.messages[0]
			q.messages = q.messages[1:]
			b.mu.Unlock()
			fmt.Fprint(w, msg)
			return
		}

		if q == nil {
			b.queues[key] = &Queue{}
			q = b.queues[key]
		}

		timeout := r.URL.Query().Get("timeout")
		if timeout == "" {
			b.mu.Unlock()
			w.WriteHeader(http.StatusNotFound)
			return
		}

		b.mu.Unlock()

		msg, err := b.waitForMessage(q, timeout)
		if err != nil {
			w.WriteHeader(http.StatusNotFound)
			return
		}

		fmt.Fprint(w, msg)
	case http.MethodPut:
		msg := r.URL.Query().Get("v")
		if msg == "" {
			w.WriteHeader(http.StatusBadRequest)
			return
		}

		b.mu.Lock()
		_, ok := b.queues[key]
		if !ok {
			b.queues[key] = &Queue{}
		}

		if len(b.queues[key].waiters) != 0 {
			ch := b.queues[key].waiters[0]
			b.queues[key].waiters = b.queues[key].waiters[1:]
			b.mu.Unlock()
			ch <- msg
			w.WriteHeader(http.StatusOK)
			return
		}

		b.queues[key].messages = append(b.queues[key].messages, msg)
		b.mu.Unlock()
		w.WriteHeader(http.StatusOK)
		return
	}
}

func (b *Broker) waitForMessage(q *Queue, timeout string) (string, error) {
	b.mu.Lock()
	ch := make(chan string)
	q.waiters = append(q.waiters, ch)
	b.mu.Unlock()
	secs, _ := strconv.Atoi(timeout)
	duration := time.Duration(secs) * time.Second

	select {
	case msg := <-ch:
		return msg, nil
	case <-time.After(duration):
		b.mu.Lock()
		for i, w := range q.waiters {
			if w == ch {
				q.waiters = append(q.waiters[:i], q.waiters[i+1:]...)
				break
			}
		}
		b.mu.Unlock()
		return "", errors.New("timeout")
	}
}

func main() {
	port := flag.Int("port", 8080, "порт сервера")
	flag.Parse()
	addr := fmt.Sprintf(":%d", *port)
	b := Broker{queues: make(map[string]*Queue)}
	http.HandleFunc("/", b.queueHandler)

	fmt.Println("start server in ", addr)

	err := http.ListenAndServe(addr, nil)
	if err != nil {
		fmt.Println("что-то не так", err)
	}
}
