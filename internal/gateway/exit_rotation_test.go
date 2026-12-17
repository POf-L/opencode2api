package gateway

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"opencode2api/internal/config"
)

// TestExitRotatorSharesTheRunningRotation pins the burst fix: while one
// rotation is in flight, another caller waits for it and adopts its outcome
// instead of being refused - the fresh egress that rotation installs is the
// one the waiting request needed.
func TestExitRotatorSharesTheRunningRotation(t *testing.T) {
	entered := make(chan struct{})
	release := make(chan struct{})
	var enteredOnce, released sync.Once
	var rotations atomic.Int32
	controller := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		enteredOnce.Do(func() { close(entered) })
		<-release
		rotations.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer controller.Close()
	defer released.Do(func() { close(release) })
	rotator := newExitRotator(&config.ExitRotationConfig{URL: controller.URL + "/rotate"})
	if rotator == nil {
		t.Fatal("no rotator for a configured controller")
	}
	first := make(chan rotateOutcome, 1)
	go func() {
		outcome, _ := rotator.call(context.Background())
		first <- outcome
	}()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("the controller never received the rotation")
	}
	second := make(chan rotateOutcome, 1)
	go func() {
		outcome, _ := rotator.call(context.Background())
		second <- outcome
	}()
	select {
	case <-second:
		t.Fatal("the second caller returned while the rotation was still running instead of sharing it")
	case <-time.After(100 * time.Millisecond):
	}
	released.Do(func() { close(release) })
	if outcome := <-first; outcome != rotateReady {
		t.Fatalf("first outcome %v, want rotateReady", outcome)
	}
	if outcome := <-second; outcome != rotateReady {
		t.Fatalf("waiting caller outcome %v, want the shared rotateReady", outcome)
	}
	if got := rotations.Load(); got != 1 {
		t.Fatalf("controller served %d rotations, want 1: the waiting caller asked again", got)
	}
}

// TestExitRotatorSharedRefusal covers the other side of sharing: a rotation
// that could not move the exit refuses every caller with it, instead of
// letting the waiters believe a fresh egress exists.
func TestExitRotatorSharedRefusal(t *testing.T) {
	entered := make(chan struct{})
	release := make(chan struct{})
	var enteredOnce, released sync.Once
	var rotations atomic.Int32
	controller := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		enteredOnce.Do(func() { close(entered) })
		<-release
		rotations.Add(1)
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer controller.Close()
	defer released.Do(func() { close(release) })
	rotator := newExitRotator(&config.ExitRotationConfig{URL: controller.URL + "/rotate"})
	if rotator == nil {
		t.Fatal("no rotator for a configured controller")
	}
	first := make(chan rotateOutcome, 1)
	go func() {
		outcome, _ := rotator.call(context.Background())
		first <- outcome
	}()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("the controller never received the rotation")
	}
	second := make(chan rotateOutcome, 1)
	go func() {
		outcome, _ := rotator.call(context.Background())
		second <- outcome
	}()
	select {
	case <-second:
		t.Fatal("the second caller returned while the rotation was still running instead of sharing it")
	case <-time.After(100 * time.Millisecond):
	}
	released.Do(func() { close(release) })
	if outcome := <-first; outcome != rotateRefused {
		t.Fatalf("first outcome %v, want rotateRefused", outcome)
	}
	if outcome := <-second; outcome != rotateRefused {
		t.Fatalf("waiting caller outcome %v, want the shared rotateRefused", outcome)
	}
	if got := rotations.Load(); got != 1 {
		t.Fatalf("controller served %d rotations, want 1", got)
	}
}
