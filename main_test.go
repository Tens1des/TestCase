package main

import (
	"fmt"
	"sync"
	"testing"
	"time"
)

func TestFIFO(t *testing.T) {
	q := &queue{}
	q.put("a")
	q.put("b")
	if m, ok := q.get(0); !ok || m != "a" {
		t.Fatalf("got %q %v", m, ok)
	}
	if m, ok := q.get(0); !ok || m != "b" {
		t.Fatalf("got %q %v", m, ok)
	}
	if _, ok := q.get(0); ok {
		t.Fatal("expected empty")
	}
}

func TestWaiterOrder(t *testing.T) {
	q := &queue{}
	ready := make(chan struct{})
	out := make([]string, 2)
	var wg sync.WaitGroup

	wg.Add(1)
	go func() {
		defer wg.Done()
		close(ready)
		m, ok := q.get(2 * time.Second)
		if !ok {
			t.Error("waiter 0: timeout")
			return
		}
		out[0] = m
	}()
	<-ready
	time.Sleep(20 * time.Millisecond)

	wg.Add(1)
	go func() {
		defer wg.Done()
		m, ok := q.get(2 * time.Second)
		if !ok {
			t.Error("waiter 1: timeout")
			return
		}
		out[1] = m
	}()
	time.Sleep(20 * time.Millisecond)

	q.put("first")
	q.put("second")
	wg.Wait()
	if out[0] != "first" || out[1] != "second" {
		t.Fatalf("order: %v", out)
	}
}

func TestTimeout404(t *testing.T) {
	q := &queue{}
	if _, ok := q.get(100 * time.Millisecond); ok {
		t.Fatal("expected timeout")
	}
}

func TestPutWakesWaiter(t *testing.T) {
	q := &queue{}
	done := make(chan string, 1)
	go func() {
		m, ok := q.get(time.Second)
		if !ok {
			t.Error("timeout")
			return
		}
		done <- m
	}()
	time.Sleep(50 * time.Millisecond)
	q.put("hello")
	select {
	case m := <-done:
		if m != "hello" {
			t.Fatalf("got %q", m)
		}
	case <-time.After(time.Second):
		t.Fatal("waiter not woken")
	}
}

func TestNoMessageLossOnTimeoutRace(t *testing.T) {
	for n := 0; n < 500; n++ {
		q := &queue{}
		got := make(chan string, 1)
		var wg sync.WaitGroup
		wg.Add(1)
		go func() {
			defer wg.Done()
			if m, ok := q.get(50 * time.Millisecond); ok {
				got <- m
			}
		}()
		time.Sleep(5 * time.Millisecond)
		want := fmt.Sprintf("msg-%d", n)
		q.put(want)
		wg.Wait()
		select {
		case m := <-got:
			if m != want {
				t.Fatalf("iter %d: got %q want %q", n, m, want)
			}
		default:
			if m, ok := q.get(0); !ok || m != want {
				t.Fatalf("iter %d: lost message, got %q ok=%v", n, m, ok)
			}
		}
	}
}

func TestConcurrent(t *testing.T) {
	b := &broker{}
	const n = 100
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			b.q("x").put(fmt.Sprintf("%d", i))
		}(i)
	}
	wg.Wait()
	seen := make(map[string]bool)
	for i := 0; i < n; i++ {
		m, ok := b.q("x").get(0)
		if !ok {
			t.Fatalf("missing message at %d", i)
		}
		if seen[m] {
			t.Fatalf("duplicate %s", m)
		}
		seen[m] = true
	}
}
