//go:build darwin || linux

package integration

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// nativeTarget reports whether tests run against the native pintle-server
// instead of Wrangler. Select it with PINTLE_TEST_TARGET=native.
func nativeTarget() bool {
	return os.Getenv("PINTLE_TEST_TARGET") == "native"
}

// metricsLog is the file holding one runtime activation's metric events:
// Wrangler's debug log, or the native server's own output.
func metricsLog(state string, activation int) string {
	name := fmt.Sprintf("wrangler-debug-%d.log", activation)
	if nativeTarget() {
		name = fmt.Sprintf("wrangler-%d.log", activation)
	}
	return filepath.Join(filepath.Dir(state), name)
}

// nativeRecords reads every authority's committed records from the native
// server's state files, keyed by file path relative to the state directory.
// Files are replaced atomically, so each read is one committed snapshot.
func nativeRecords(t *testing.T, state string) map[string]map[string]string {
	t.Helper()
	result := map[string]map[string]string{}
	err := filepath.WalkDir(state, func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() || !strings.HasSuffix(path, ".json") {
			return err
		}
		raw, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		var records map[string]string
		if err := json.Unmarshal(raw, &records); err != nil {
			return err
		}
		rel, err := filepath.Rel(state, path)
		result[rel] = records
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	return result
}

// nativeSessionStats computes sessionStats' fields from native state files.
// "allocated" is the file size, the closest analogue of SQLite's pages.
func nativeSessionStats(t *testing.T, state string) []object {
	t.Helper()
	var out []object
	for rel, rows := range nativeRecords(t, state) {
		sessions, receipts, pending, bytes := 0, 0, 0, 0
		for k, v := range rows {
			bytes += len(k) + len(v)
			if !strings.HasPrefix(k, "session/") || v == "null" {
				continue
			}
			sessions++
			var s struct {
				Entries map[string]struct {
					Waiting *struct {
						State string `json:"state"`
					} `json:"waiting"`
				} `json:"entries"`
			}
			if err := json.Unmarshal([]byte(v), &s); err != nil {
				t.Fatal(err)
			}
			receipts += len(s.Entries)
			for _, e := range s.Entries {
				if e.Waiting != nil && e.Waiting.State == "Pending" {
					pending++
				}
			}
		}
		info, err := os.Stat(filepath.Join(state, rel))
		if err != nil {
			t.Fatal(err)
		}
		fence, ok := rows["fence"]
		if !ok {
			fence = "0"
		}
		out = append(out, object{"rows": float64(len(rows)), "sessions": float64(sessions), "receipts": float64(receipts), "pending": float64(pending), "bytes": float64(bytes), "allocated": float64(info.Size()), "fence": fence})
	}
	return out
}

// seedNativeCounters is seedLocalCounters for the native server's state files.
func seedNativeCounters(t *testing.T, state, fence, revision string) {
	t.Helper()
	all := nativeRecords(t, state)
	if len(all) != 1 {
		t.Fatalf("expected exactly one authority, found %d", len(all))
	}
	for rel, rows := range all {
		for _, k := range []string{"owner", "fence", "revision"} {
			if _, used := rows[k]; used {
				t.Fatal("expected unused mutex")
			}
		}
		rows["fence"], rows["revision"] = fence, revision
		if semaphore, ok := rows["semaphore"]; ok {
			if semaphore != `{"slots":[]}` {
				t.Fatal("expected unused semaphore")
			}
			slots, _ := json.Marshal(object{"slots": []object{{"fence": fence, "owner": nil}, {"fence": "0", "owner": nil}}})
			rows["semaphore"] = string(slots)
		} else {
			rows["owner"] = "null" // Released mutex with existing fencing history.
		}
		raw, err := json.Marshal(rows)
		if err != nil {
			t.Fatal(err)
		}
		path := filepath.Join(state, rel)
		if err = os.WriteFile(path+".seed", raw, 0600); err != nil {
			t.Fatal(err)
		}
		if err = os.Rename(path+".seed", path); err != nil {
			t.Fatal(err)
		}
	}
}


// nativeCommand starts pintle-server with the configuration Wrangler would
// see: config vars, then .dev.vars next to the config, then --var overrides.
func nativeCommand(t *testing.T, root, state, config, port string, variables []string) *exec.Cmd {
	t.Helper()
	env := map[string]string{}
	raw, err := os.ReadFile(config)
	if err != nil {
		t.Fatal(err)
	}
	var cfg struct {
		Vars map[string]string `json:"vars"`
	}
	if err = json.Unmarshal(raw, &cfg); err != nil {
		t.Fatal(err)
	}
	for k, v := range cfg.Vars {
		env[k] = v
	}
	if f, err := os.Open(filepath.Join(filepath.Dir(config), ".dev.vars")); err == nil {
		scanner := bufio.NewScanner(f)
		scanner.Buffer(make([]byte, 64*1024), 1024*1024)
		for scanner.Scan() {
			k, v, ok := strings.Cut(scanner.Text(), "=")
			if !ok {
				continue
			}
			v = strings.TrimSpace(v)
			if len(v) >= 2 && (v[0] == '\'' || v[0] == '"') && v[len(v)-1] == v[0] {
				v = v[1 : len(v)-1]
			}
			env[strings.TrimSpace(k)] = v
		}
		f.Close()
	}
	for _, variable := range variables {
		k, v, _ := strings.Cut(variable, ":")
		env[k] = v
	}
	env["PINTLE_LISTEN"] = "127.0.0.1:" + port
	env["PINTLE_STATE_DIR"] = state
	binary := os.Getenv("PINTLE_SERVER_BIN")
	if binary == "" {
		binary = filepath.Join(root, "target/debug/pintle-server")
	}
	cmd := exec.Command(binary)
	cmd.Dir = root
	// Only the computed configuration and PATH; never the developer's PINTLE_* values.
	cmd.Env = []string{"PATH=" + os.Getenv("PATH")}
	for k, v := range env {
		cmd.Env = append(cmd.Env, k+"="+v)
	}
	return cmd
}
