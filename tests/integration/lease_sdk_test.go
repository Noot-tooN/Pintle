//go:build darwin || linux

package integration

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect"
	pintle "github.com/Noot-tooN/Pintle/sdk/go/pintle"
)

func leaseSetup(t *testing.T, variables ...string) (string, string, string, string, string, *runtime) {
	t.Helper()
	root, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	run := runtimeRunDir(t, root, "lease-")
	t.Logf("lease runtime state: %s", run)
	a, b := token(t), token(t)
	auth, _ := json.Marshal([]object{{"token": a, "tenant": "tenant-a", "subject": "alice", "namespaces": []string{"test"}}, {"token": b, "tenant": "tenant-a", "subject": "bob", "namespaces": []string{"test"}}})
	vars := filepath.Join(run, ".dev.vars")
	if err := os.WriteFile(vars, []byte("PINTLE_TEST_CREDENTIALS='"+string(auth)+"'\n"), 0600); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.Remove(vars) })
	config := protocolConfig(t, root, run)
	state := filepath.Join(run, "state")
	r := start(t, root, state, config, 0, variables...)
	return root, state, config, a, b, r
}
func sdk(t *testing.T, base, credential string, h connect.HTTPClient) *pintle.Client {
	t.Helper()
	c, err := pintle.NewWithHTTPClient(base, credential, h)
	if err != nil {
		t.Fatal(err)
	}
	return c
}
func requireLease(t *testing.T, g *pintle.GrantResult, err error) *pintle.Lease {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
	if g == nil || g.Receipt == nil || g.Current == nil || g.State != pintle.Active {
		t.Fatalf("not an active grant: state/result %v", g)
	}
	return g.Current
}
func openSession(t *testing.T, c *pintle.Client, key string) *pintle.Session {
	t.Helper()
	s, err := c.OpenSession(context.Background(), pintle.Resource{Namespace: "test", Key: key})
	if err != nil {
		t.Fatal(err)
	}
	return s
}
// must unwraps request preparation; a panic fails the calling test.
func must[T any](request T, err error) T {
	if err != nil {
		panic(err)
	}
	return request
}
func TestLeaseSDK(t *testing.T) {
	root, state, config, a, b, r := leaseSetup(t)
	c := sdk(t, r.base, a, client)
	other := sdk(t, r.base, b, client)
	ctx := context.Background()
	t.Run("lifecycle_and_immutable_recovery", func(t *testing.T) {
		s := openSession(t, c, "lifecycle")
		request := must(s.NewAcquire("worker", 30*time.Second))
		first, err := c.TryAcquire(ctx, request)
		l := requireLease(t, first, err)
		assertSame(t, l.FencingToken, "1")
		renewedRequest := must(s.NewRenew(*l, 60*time.Second))
		result, err := c.Renew(ctx, renewedRequest)
		updated := requireLease(t, result, err)
		assertSame(t, updated.FencingToken, "1")
		assertSame(t, updated.Revision, "2")
		replay, err := c.TryAcquire(ctx, request)
		requireLease(t, replay, err)
		assertSame(t, replay.Replayed, true)
		assertSame(t, *replay.Receipt, *first.Receipt)
		assertSame(t, *replay.Current, *updated)
		// Another principal cannot use alice's session, even with her request.
		_, err = other.Renew(ctx, renewedRequest)
		expectCode(t, err, connect.CodePermissionDenied)
		forged := *updated
		forged.LeaseID = token(t)
		_, err = c.Renew(ctx, must(s.NewRenew(forged, 60*time.Second)))
		expectCode(t, err, connect.CodePermissionDenied)
		releaseRequest := must(s.NewRelease(*updated))
		released, err := c.Release(ctx, releaseRequest)
		if err != nil {
			t.Fatal(err)
		}
		assertSame(t, released.Revision, "3")
		status, err := c.GetAttemptStatus(ctx, request.Resource, request.RequestID, request.Attempt)
		if err != nil {
			t.Fatal(err)
		}
		assertSame(t, status.Acquired.State, pintle.Released)
		assertSame(t, status.Acquired.Current, (*pintle.Lease)(nil))
		successorSession := openSession(t, other, "lifecycle")
		next, err := other.TryAcquire(ctx, must(successorSession.NewAcquire("worker", 30*time.Second)))
		successor := requireLease(t, next, err)
		assertSame(t, successor.FencingToken, "2")
		again, err := c.Release(ctx, releaseRequest)
		if err != nil {
			t.Fatal(err)
		}
		assertSame(t, again.Replayed, true)
		assertSame(t, again.Revision, "3")
		_, err = c.Renew(ctx, must(s.NewRenew(*l, 60*time.Second)))
		expectCode(t, err, connect.CodePermissionDenied)
		status, err = c.GetAttemptStatus(ctx, request.Resource, request.RequestID, request.Attempt)
		if err != nil {
			t.Fatal(err)
		}
		assertSame(t, status.Acquired.State, pintle.Superseded)
		_, err = other.GetAttemptStatus(ctx, request.Resource, request.RequestID, request.Attempt)
		expectCode(t, err, connect.CodePermissionDenied)
		// A prepared but unsent attempt has no committed receipt.
		unsent := must(s.NewAcquire("worker", 30*time.Second))
		_, err = c.GetAttemptStatus(ctx, unsent.Resource, unsent.RequestID, unsent.Attempt)
		expectCode(t, err, connect.CodeNotFound)
	})
	t.Run("missing_attempt_is_rejected", func(t *testing.T) {
		_, err := c.TryAcquire(ctx, pintle.AcquireRequest{Resource: pintle.Resource{Namespace: "test", Key: "no-session"}, RequestID: "id", HolderRef: "worker", TTL: time.Second})
		if err == nil {
			t.Fatal("expected client-side rejection without a session attempt")
		}
	})
	t.Run("concurrent_sdk_requests", func(t *testing.T) {
		var wg sync.WaitGroup
		gate := make(chan struct{})
		results := make(chan *pintle.GrantResult, 24)
		errors := make(chan error, 24)
		request := must(openSession(t, c, "sdk-retries").NewAcquire("worker", 30*time.Second))
		for i := 0; i < 24; i++ {
			wg.Add(1)
			go func() { defer wg.Done(); <-gate; res, err := c.TryAcquire(ctx, request); results <- res; errors <- err }()
		}
		close(gate)
		wg.Wait()
		close(results)
		close(errors)
		for err := range errors {
			if err != nil {
				t.Fatal(err)
			}
		}
		fresh := 0
		var capability string
		for res := range results {
			l := requireLease(t, res, nil)
			if capability == "" {
				capability = l.LeaseID
			}
			assertSame(t, l.LeaseID, capability)
			assertSame(t, l.FencingToken, "1")
			if !res.Replayed {
				fresh++
			}
		}
		assertSame(t, fresh, 1)
	})
	t.Run("distinct_request_contention", func(t *testing.T) {
		s := openSession(t, c, "sdk-contention")
		requests := make([]pintle.AcquireRequest, 24)
		for i := range requests {
			requests[i] = must(s.NewAcquire("worker", 60*time.Second))
		}
		var wg sync.WaitGroup
		gate := make(chan struct{})
		type result struct {
			grant *pintle.GrantResult
			err   error
		}
		results := make(chan result, len(requests))
		for _, request := range requests {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-gate
				g, err := c.TryAcquire(ctx, request)
				results <- result{g, err}
			}()
		}
		close(gate)
		wg.Wait()
		close(results)
		winners, contended := 0, 0
		for result := range results {
			if result.err != nil {
				t.Fatal(result.err)
			}
			if result.grant.Contended {
				contended++
				continue
			}
			l := requireLease(t, result.grant, nil)
			assertSame(t, l.FencingToken, "1")
			assertSame(t, result.grant.Replayed, false)
			winners++
		}
		assertSame(t, winners, 1)
		assertSame(t, contended, 23)
	})
	t.Run("lost_response_then_status_and_restart", func(t *testing.T) {
		observed := make(chan struct{}, 1)
		proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
			upstream, err := http.NewRequestWithContext(req.Context(), req.Method, r.base+req.URL.Path, req.Body)
			if err != nil {
				http.Error(w, "request", 500)
				return
			}
			upstream.Header = req.Header.Clone()
			res, err := client.Do(upstream)
			if err != nil {
				http.Error(w, "upstream", 500)
				return
			}
			defer res.Body.Close()
			_, err = io.Copy(io.Discard, res.Body)
			if err != nil || res.StatusCode != 200 {
				http.Error(w, "upstream response", 500)
				return
			}
			observed <- struct{}{}
			conn, _, err := w.(http.Hijacker).Hijack()
			if err == nil {
				conn.Close()
			}
		}))
		defer proxy.Close()
		lost := sdk(t, proxy.URL, a, client)
		s := openSession(t, c, "lost")
		request := must(s.NewAcquire("worker", 60*time.Second))
		_, err := lost.TryAcquire(ctx, request)
		if err == nil {
			t.Fatal("expected lost response")
		}
		select {
		case <-observed:
		case <-time.After(5 * time.Second):
			t.Fatal("upstream did not acknowledge")
		}
		before, err := c.GetAttemptStatus(ctx, request.Resource, request.RequestID, request.Attempt)
		if err != nil {
			t.Fatal(err)
		}
		r.stop()
		r = start(t, root, state, config, 1)
		c = sdk(t, r.base, a, client)
		replay, err := c.TryAcquire(ctx, request)
		requireLease(t, replay, err)
		assertSame(t, replay.Replayed, true)
		assertSame(t, *replay.Receipt, *before.Acquired.Receipt)
		_, err = c.Release(ctx, must(s.NewRelease(*replay.Current)))
		if err != nil {
			t.Fatal(err)
		}
	})
	r.stop()
}
