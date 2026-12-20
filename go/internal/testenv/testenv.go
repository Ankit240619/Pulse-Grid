// Package testenv helps integration tests that need external services.
package testenv

import (
	"os"
	"testing"
)

// Unavailable skips the test because a dependency is unreachable, or fails
// it when REQUIRE_INTEGRATION is set (CI), so a broken CI service can never
// pass silently.
func Unavailable(t testing.TB, format string, args ...any) {
	t.Helper()
	if os.Getenv("REQUIRE_INTEGRATION") != "" {
		t.Fatalf("integration dependency unavailable (REQUIRE_INTEGRATION is set): "+format, args...)
	}
	t.Skipf(format, args...)
}

// Getenv returns the env var or def.
func Getenv(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}
