package unit_test_common

import (
	"bufio"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
)

const (
	repoTestEnvDir       = "unit_test_common"
	repoLocalTestEnvName = "test_env.local"
	userTestEnvRelPath   = ".config/mongoshake/test.env"
	envTestEnvFile       = "MONGOSHAKE_TEST_ENV_FILE"
	envVarPrefix         = "MONGOSHAKE_TEST_"
)

var (
	testEnvLoadOnce   sync.Once
	testEnvFileLayers []map[string]string
)

type testEnvKV struct {
	key   string
	value string
}

// ensureTestEnvLoaded loads local test credentials once before any
// MONGOSHAKE_TEST_* variable is read. Priority: process env >
// explicit MONGOSHAKE_TEST_ENV_FILE > repo-local
// unit_test_common/test_env.local > ~/.config/mongoshake/test.env. Values are
// never logged. An unreadable explicit path or a file that fails to parse
// panics during package initialization (fail loud, never silently fall back).
func ensureTestEnvLoaded() {
	testEnvLoadOnce.Do(func() {
		explicitPath, autoPaths, err := testEnvSearchPaths()
		if err != nil {
			panic(fmt.Sprintf("unit_test_common: %v", err))
		}
		layers, err := loadTestEnvLayers(explicitPath, autoPaths)
		if err != nil {
			panic(fmt.Sprintf("unit_test_common: %v", err))
		}
		testEnvFileLayers = layers
	})
}

func testEnvSearchPaths() (string, []string, error) {
	explicit := strings.TrimSpace(os.Getenv(envTestEnvFile))
	var auto []string
	repoLocal, err := findRepoLocalTestEnv()
	if err != nil {
		return "", nil, err
	}
	if repoLocal != "" {
		auto = append(auto, repoLocal)
	}
	if home, err := os.UserHomeDir(); err == nil && home != "" {
		auto = append(auto, filepath.Join(home, filepath.FromSlash(userTestEnvRelPath)))
	}
	return explicit, auto, nil
}

// findRepoLocalTestEnv locates unit_test_common/test_env.local by walking up
// from the current working directory; tests run with cwd set to their package
// directory, avoiding runtime.Caller paths that break under -trimpath.
func findRepoLocalTestEnv() (string, error) {
	cwd, err := os.Getwd()
	if err != nil {
		return "", fmt.Errorf("determine test working directory: %w", err)
	}
	return findRepoLocalTestEnvFrom(cwd)
}

func findRepoLocalTestEnvFrom(start string) (string, error) {
	dir := filepath.Clean(start)
	for {
		candidates := []string{filepath.Join(dir, repoTestEnvDir, repoLocalTestEnvName)}
		if filepath.Base(dir) == repoTestEnvDir {
			candidates = append(candidates, filepath.Join(dir, repoLocalTestEnvName))
		}
		for _, candidate := range candidates {
			info, err := os.Stat(candidate)
			if err == nil {
				if !info.Mode().IsRegular() {
					return "", fmt.Errorf("test env path %s is not a regular file", candidate)
				}
				return candidate, nil
			}
			if !os.IsNotExist(err) {
				return "", fmt.Errorf("stat test env file %s: %w", candidate, err)
			}
		}
		// Stop at module/repository boundaries so discovery never escapes the
		// current checkout.
		for _, marker := range []string{"go.mod", ".git"} {
			_, err := os.Stat(filepath.Join(dir, marker))
			if err == nil {
				return "", nil
			}
			if !os.IsNotExist(err) {
				return "", fmt.Errorf("stat module marker %s: %w", filepath.Join(dir, marker), err)
			}
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			return "", nil
		}
		dir = parent
	}
}

// loadTestEnvLayers parses each file into its own layer so alias resolution
// (MONGOSHAKE_TEST_URL_LEGACY vs MONGOSHAKE_TEST_URL) can honor source order.
// An explicit MONGOSHAKE_TEST_ENV_FILE path must exist and be readable;
// auto-discovered files may fall back only when they truly do not exist.
func loadTestEnvLayers(explicitPath string, autoPaths []string) ([]map[string]string, error) {
	var layers []map[string]string
	appendLayer := func(path string, data []byte) error {
		kvs, err := parseTestEnvFile(string(data))
		if err != nil {
			return fmt.Errorf("parse test env file %s: %w", path, err)
		}
		layer := make(map[string]string)
		for _, kv := range kvs {
			// Preserve first-wins semantics within a file so duplicate URL keys
			// cannot silently switch the test target.
			if _, exists := layer[kv.key]; exists {
				continue
			}
			layer[kv.key] = kv.value
		}
		layers = append(layers, layer)
		return nil
	}
	if explicitPath != "" {
		data, err := os.ReadFile(explicitPath)
		if err != nil {
			return nil, fmt.Errorf("explicit test env file %s: %w", explicitPath, err)
		}
		if err := appendLayer(explicitPath, data); err != nil {
			return nil, err
		}
	}
	for _, path := range autoPaths {
		data, err := os.ReadFile(path)
		if err != nil {
			if os.IsNotExist(err) {
				continue
			}
			return nil, fmt.Errorf("test env file %s: %w", path, err)
		}
		if err := appendLayer(path, data); err != nil {
			return nil, err
		}
	}
	return layers, nil
}

func testEnvFileLookup(key string) (string, bool) {
	ensureTestEnvLoaded()
	for _, layer := range testEnvFileLayers {
		if v, ok := layer[key]; ok {
			return v, true
		}
	}
	return "", false
}

func testEnvLookup(key string) (string, bool) {
	ensureTestEnvLoaded()
	if v, ok := os.LookupEnv(key); ok {
		return v, true
	}
	return testEnvFileLookup(key)
}

func testEnvValue(key string) string {
	v, _ := testEnvLookup(key)
	return v
}

func parseTestEnvFile(data string) ([]testEnvKV, error) {
	data = strings.TrimPrefix(data, "\ufeff")
	var out []testEnvKV
	scanner := bufio.NewScanner(strings.NewReader(data))
	scanner.Buffer(make([]byte, 0, 64*1024), 1024*1024)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		if strings.HasPrefix(line, "export") && len(line) > len("export") &&
			(line[len("export")] == ' ' || line[len("export")] == '\t') {
			line = strings.TrimSpace(line[len("export"):])
		}
		keyPart, value, ok := strings.Cut(line, "=")
		if !ok {
			continue
		}
		key := strings.TrimSpace(keyPart)
		if !isTestEnvKey(key) {
			continue
		}
		value = strings.TrimSpace(value)
		if len(value) > 0 && (value[0] == '"' || value[0] == '\'') {
			if len(value) < 2 || value[len(value)-1] != value[0] {
				return nil, errors.New("unterminated quoted test env value")
			}
			value = value[1 : len(value)-1]
		}
		out = append(out, testEnvKV{key: key, value: value})
	}
	if err := scanner.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

func isTestEnvKey(key string) bool {
	if !strings.HasPrefix(key, envVarPrefix) || len(key) == len(envVarPrefix) {
		return false
	}
	for i := len(envVarPrefix); i < len(key); i++ {
		c := key[i]
		if (c < 'A' || c > 'Z') && (c < '0' || c > '9') && c != '_' {
			return false
		}
	}
	return true
}
