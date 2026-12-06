//go:build darwin || linux

package integration

import (
	"bufio"
	"encoding/json"
	"fmt"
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

// requireWrangler skips a check that depends on the Worker runtime itself,
// such as inspecting Wrangler's local SQLite files.
func requireWrangler(t *testing.T, reason string) {
	t.Helper()
	if nativeTarget() {
		t.Skip("native server: " + reason)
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
