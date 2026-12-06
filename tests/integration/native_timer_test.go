//go:build darwin || linux

package integration

import (
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"
	v1 "github.com/Noot-tooN/Pintle/gen/go/pintle/v1"
	"github.com/Noot-tooN/Pintle/gen/go/pintle/v1/pintlev1connect"
	pintle "github.com/Noot-tooN/Pintle/sdk/go/pintle"
)

func requireNative(t *testing.T) {
	t.Helper()
	if !nativeTarget() {
		t.Skip("native server only: set PINTLE_TEST_TARGET=native")
	}
}

// persistedOwner reads the mutex owner record straight from the native server's
// state files. Asking the server would drive the queue inside that request's
// own transaction, so it could not show that the timer alone made progress.
func persistedOwner(t *testing.T, state string) (acquisition, fence string) {
	t.Helper()
	err := filepath.WalkDir(state, func(path string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() || !strings.HasSuffix(path, ".json") {
			return err
		}
		raw, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		var records map[string]string
		if err = json.Unmarshal(raw, &records); err != nil {
			return err
		}
		if owner := records["owner"]; owner != "" && owner != "null" {
			var lease struct {
				AcquisitionID string `json:"acquisition_id"`
				Fence         string `json:"fence"`
			}
			if err = json.Unmarshal([]byte(owner), &lease); err != nil {
				return err
			}
			acquisition, fence = lease.AcquisitionID, lease.Fence
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return acquisition, fence
}

// A waiter queued behind a short lease is granted when the lease expires, with
// no client request after the waiter's own Acquire returned Pending. With
// restart, the server is replaced while the waiter is pending, so only the
// startup scan can schedule the expiry.
func TestNativeTimerOnlyProgress(t *testing.T) {
	requireNative(t)
	for _, restart := range []bool{false, true} {
		t.Run(map[bool]string{false: "running", true: "after_restart"}[restart], func(t *testing.T) {
			root, state, config, a, b, r := leaseSetup(t)
			defer func() { r.stop() }()
			ctx := context.Background()
			const key = "timer-only"
			const ownerTTL = 3 * time.Second
			owner := sdk(t, r.base, a, client)
			s := openSession(t, owner, key)
			g, err := owner.TryAcquire(ctx, must(s.NewAcquire("owner", ownerTTL)))
			l := requireLease(t, g, err)
			expires := time.UnixMilli(int64(l.ExpiresAtUnixMS))

			session, err := openRPCSession(t, r.base, b, &v1.ResourceId{Namespace: "test", Key: key}, nil)
			if err != nil {
				t.Fatal(err)
			}
			acquisition := rpcRequest(key, "waiter", "waiter")
			acquisition.Attempt = rpcAttempt(session, 1)
			req := connect.NewRequest(&v1.AcquireRequest{Acquisition: acquisition, WaitTimeoutMs: 60_000})
			req.Header().Set("Authorization", "Bearer "+b)
			// A short request deadline makes the server return Pending well
			// before the owner expires; the durable intent stays queued.
			held, cancel := context.WithTimeout(ctx, time.Second)
			res, err := pintlev1connect.NewLockServiceClient(client, r.base).Acquire(held, req)
			cancel()
			if err != nil {
				t.Fatal(err)
			}
			if res.Msg.GetWaiting() != v1.WaitState_WAIT_STATE_PENDING {
				t.Fatalf("expected a pending waiter, got %v", res.Msg)
			}
			if time.Now().After(expires) {
				t.Fatal("owner expired before the waiter was queued; timing assumption broken")
			}
			if id, _ := persistedOwner(t, state); id != g.Receipt.AcquisitionID {
				t.Fatalf("owner changed before expiry: %q", id)
			}
			// From here on: no client request reaches the server.
			if restart {
				r.stop()
				r = start(t, root, state, config, 1) // readiness polls /health only
			}
			deadline := expires.Add(10 * time.Second)
			for {
				id, fence := persistedOwner(t, state)
				if id == "waiter" {
					assertSame(t, fence, "2")
					return
				}
				if time.Now().After(deadline) {
					t.Fatalf("no timer-driven grant; persisted owner %q", id)
				}
				time.Sleep(100 * time.Millisecond)
			}
		})
	}
}

// A second server must refuse a state directory that another server holds.
func TestNativeStateDirectoryLock(t *testing.T) {
	requireNative(t)
	root, state, config, _, _, r := leaseSetup(t)
	defer r.stop()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	second := nativeCommand(t, root, state, config, freePort(t), nil)
	cmd := exec.CommandContext(ctx, second.Path)
	cmd.Dir, cmd.Env = second.Dir, second.Env
	out, err := cmd.CombinedOutput()
	if err == nil || ctx.Err() != nil {
		t.Fatalf("second server did not refuse the locked state directory: %v\n%s", err, out)
	}
	if !strings.Contains(string(out), "locked by another pintle-server") {
		t.Fatalf("unexpected refusal: %s", out)
	}
	// The first server is unaffected.
	if _, err := sdk(t, r.base, token(t), client).OpenSession(context.Background(), pintle.Resource{Namespace: "test", Key: "lock"}); connect.CodeOf(err) != connect.CodeUnauthenticated {
		t.Fatalf("first server unhealthy: %v", err)
	}
}
