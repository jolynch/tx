package fsync

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/jolynch/tx/internal/faults"
)

func TestSyncfsDirCanceledContextReturnsPromptly(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	start := time.Now()
	var stderr bytes.Buffer
	SyncfsDir(ctx, t.TempDir(), time.Second, &stderr)
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("SyncfsDir took %s, want prompt return", elapsed)
	}
	if got := stderr.String(); !strings.Contains(got, "syncfs:") && !strings.Contains(got, "WARNING: syncfs") {
		t.Fatalf("SyncfsDir log = %q, want syncfs log output", got)
	}
}

func TestSyncfsDirHeartbeatsWhileWaiting(t *testing.T) {
	prevSyncfs := loadSyncfsFunc()
	started := make(chan struct{})
	release := make(chan struct{})
	syncfsFunc.Store(syncfsFuncType(func(fd int) error {
		close(started)
		<-release
		return nil
	}))
	defer func() {
		syncfsFunc.Store(prevSyncfs)
	}()

	var stderr bytes.Buffer
	done := make(chan struct{})
	go func() {
		defer close(done)
		SyncfsDir(context.Background(), t.TempDir(), 10*time.Millisecond, &stderr)
	}()

	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for syncfs to start")
	}
	time.Sleep(25 * time.Millisecond)
	close(release)
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for SyncfsDir to return")
	}

	got := stderr.String()
	if !strings.Contains(got, "final-syncfs:") || !strings.Contains(got, "waiting") {
		t.Fatalf("SyncfsDir output = %q, want waiting heartbeat", got)
	}
	if !strings.Contains(got, "outstanding=0 files") {
		t.Fatalf("SyncfsDir output = %q, want outstanding file count", got)
	}
}

// TestSyncfsDirReturnsError checks SyncfsDir returns nil only when syncfs
// completes: a failed syncfs, a timeout, and a cancellation each return an
// error, whether or not it reports progress while waiting. A blocked syncfs
// stands in for a slow one, so the context always ends first.
func TestSyncfsDirReturnsError(t *testing.T) {
	prev := loadSyncfsFunc()
	defer syncfsFunc.Store(prev)
	for _, progress := range []time.Duration{0, 5 * time.Millisecond} {
		t.Run(fmt.Sprintf("progress=%s", progress), func(t *testing.T) {
			t.Run("healthy", func(t *testing.T) {
				syncfsFunc.Store(prev)
				inj := faults.New(faults.Config{Seed: 1})
				if err := SyncfsDir(context.Background(), t.TempDir(), progress, io.Discard, WithFaults(inj)); err != nil {
					t.Fatalf("SyncfsDir = %v, want nil", err)
				}
			})
			t.Run("injected failure", func(t *testing.T) {
				syncfsFunc.Store(prev)
				inj := faults.New(faults.Config{Seed: 1, Specs: map[faults.Family]string{faults.FamilySys: "syncfs.fail=1"}})
				var stderr bytes.Buffer
				if err := SyncfsDir(context.Background(), t.TempDir(), progress, &stderr, WithFaults(inj)); err == nil {
					t.Fatalf("SyncfsDir = nil after syncfs failed; stderr %q", stderr.String())
				}
				if !strings.Contains(stderr.String(), "filesystem sync failed") {
					t.Fatalf("SyncfsDir output = %q, want the failure on stderr", stderr.String())
				}
			})
			t.Run("slow failure", func(t *testing.T) {
				// The error arrives after a progress tick, when progress is on.
				syncfsFunc.Store(syncfsFuncType(func(int) error {
					time.Sleep(20 * time.Millisecond)
					return syscall.EIO
				}))
				if err := SyncfsDir(context.Background(), t.TempDir(), progress, io.Discard); err == nil {
					t.Fatal("SyncfsDir = nil after syncfs returned EIO")
				}
			})
			for _, tc := range []struct {
				name string
				ctx  func() (context.Context, context.CancelFunc)
				want string
			}{
				{"expired", func() (context.Context, context.CancelFunc) {
					return context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
				}, "timed out"},
				{"times out waiting", func() (context.Context, context.CancelFunc) {
					return context.WithTimeout(context.Background(), 30*time.Millisecond)
				}, "timed out"},
				{"canceled", func() (context.Context, context.CancelFunc) {
					ctx, cancel := context.WithCancel(context.Background())
					cancel()
					return ctx, cancel
				}, "canceled"},
			} {
				t.Run(tc.name, func(t *testing.T) {
					release := make(chan struct{})
					defer close(release)
					syncfsFunc.Store(syncfsFuncType(func(int) error {
						<-release
						return nil
					}))
					ctx, cancel := tc.ctx()
					defer cancel()
					var stderr bytes.Buffer
					if err := SyncfsDir(ctx, t.TempDir(), progress, &stderr); err == nil {
						t.Fatalf("SyncfsDir = nil though its context ended first; stderr %q", stderr.String())
					}
					if got := stderr.String(); !strings.Contains(got, "WARNING: final-syncfs") || !strings.Contains(got, tc.want) {
						t.Fatalf("SyncfsDir output = %q, want a WARNING saying %q", got, tc.want)
					}
				})
			}
		})
	}
}

func TestSyncfsDirInjectedFailureSkipsSync(t *testing.T) {
	prev := loadSyncfsFunc()
	defer syncfsFunc.Store(prev)
	var calls atomic.Int64
	syncfsFunc.Store(syncfsFuncType(func(int) error {
		calls.Add(1)
		return nil
	}))
	inj := faults.New(faults.Config{Seed: 1, Specs: map[faults.Family]string{faults.FamilySys: "syncfs.fail=1"}})
	var stderr bytes.Buffer
	SyncfsDir(context.Background(), t.TempDir(), 0, &stderr, WithFaults(inj))
	if calls.Load() != 0 {
		t.Fatal("syncfs ran after its gate failed")
	}
	if !strings.Contains(stderr.String(), "filesystem sync failed") {
		t.Fatalf("SyncfsDir output = %q, want failure", stderr.String())
	}
	if got := inj.Counts().Sys[faults.SysSyncfs]; got != 1 {
		t.Fatalf("syncfs gate asked %d times, want 1", got)
	}
}

func TestDefaultSyncfsRejectsInvalidDescriptor(t *testing.T) {
	if err := loadSyncfsFunc()(-1); !errors.Is(err, syscall.EBADF) {
		t.Fatalf("default syncfs(-1) = %v, want EBADF", err)
	}
}
