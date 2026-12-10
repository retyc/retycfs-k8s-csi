package driver

import (
	"slices"
	"testing"
	"time"
)

// local-file: patterns, or "none" alone, as the chart's ValidatingAdmissionPolicy accepts them.
func TestParseMountSettingsLocalFile(t *testing.T) {
	for _, tc := range []struct {
		raw  string
		want []string // nil: refused
	}{
		{"*.tmp  .~lock*", []string{"*.tmp", ".~lock*"}},
		{"none", []string{"none"}},
		{" none ", []string{"none"}},
		{"nonesuch *.tmp", []string{"nonesuch", "*.tmp"}},
		{"none *.tmp", nil},
		{"*.tmp none", nil},
		{"none none", nil},
	} {
		ms, err := parseMountSettings(map[string]string{AnnotationUID: "1000", AnnotationLocalFile: tc.raw})
		switch {
		case tc.want == nil && err == nil:
			t.Errorf("local-file %q accepted as %q", tc.raw, ms.Options.LocalFile)
		case tc.want != nil && err != nil:
			t.Errorf("local-file %q: %v", tc.raw, err)
		case tc.want != nil && !slices.Equal(ms.Options.LocalFile, tc.want):
			t.Errorf("local-file %q = %q, want %q", tc.raw, ms.Options.LocalFile, tc.want)
		}
	}
}

// cache-ttl: a positive duration; 0, which the mount pod would ignore, is refused.
func TestParseMountSettingsCacheTTL(t *testing.T) {
	for _, tc := range []struct {
		raw  string
		want time.Duration // 0: refused
	}{
		{"30s", 30 * time.Second},
		{"1h30m", 90 * time.Minute},
		{"0", 0},
		{"0s", 0},
		{"-1s", 0},
		{"soon", 0},
	} {
		ms, err := parseMountSettings(map[string]string{AnnotationUID: "1000", AnnotationCacheTTL: tc.raw})
		switch {
		case tc.want == 0 && err == nil:
			t.Errorf("cache-ttl %q accepted as %s", tc.raw, ms.Options.CacheTTL)
		case tc.want != 0 && (err != nil || ms.Options.CacheTTL != tc.want):
			t.Errorf("cache-ttl %q = %s, %v; want %s", tc.raw, ms.Options.CacheTTL, err, tc.want)
		}
	}
}

// Mount pod resources: a new claim's request is accepted up to the limit given with it; at stage,
// any is read (and lowered to its limit, see mountpod.Manager.Capped).
func TestCheckMountRequests(t *testing.T) {
	for _, tc := range []struct {
		settings map[string]string
		ok       bool
	}{
		{map[string]string{AnnotationMountMemoryRequest: "512Mi", AnnotationMountMemoryLimit: "512Mi"}, true},
		{map[string]string{AnnotationMountMemoryRequest: "1Gi"}, true},
		{map[string]string{AnnotationMountCPURequest: "2", AnnotationMountMemoryLimit: "1Gi"}, true},
		{map[string]string{AnnotationMountMemoryRequest: "1Gi", AnnotationMountMemoryLimit: "512Mi"}, false},
		{map[string]string{AnnotationMountCPURequest: "200m", AnnotationMountCPULimit: "100m"}, false},
	} {
		if err := checkMountRequests(tc.settings); (err == nil) != tc.ok {
			t.Errorf("%v: err = %v, want ok %t", tc.settings, err, tc.ok)
		}
		if _, err := parseMountResources(tc.settings); err != nil {
			t.Errorf("%v: parseMountResources = %v", tc.settings, err)
		}
	}
}

// warmup-depth: an integer from 0 (every level), as the chart's ValidatingAdmissionPolicy accepts it.
func TestParseMountSettingsWarmupDepth(t *testing.T) {
	for _, tc := range []struct {
		raw  string
		want int // -1: refused
	}{
		{"0", 0},
		{"3", 3},
		{"007", 7},
		{"2147483647", 2147483647},
		{"2147483648", -1},
		{"-1", -1},
		{"+2", -1},
		{"two", -1},
		{"", -1},
	} {
		ms, err := parseMountSettings(map[string]string{AnnotationUID: "1000", AnnotationWarmupDepth: tc.raw})
		switch {
		case tc.want < 0 && err == nil:
			t.Errorf("warmup-depth %q accepted as %d", tc.raw, ms.Options.WarmupDepth)
		case tc.want >= 0 && err != nil:
			t.Errorf("warmup-depth %q: %v", tc.raw, err)
		case tc.want >= 0 && ms.Options.WarmupDepth != tc.want:
			t.Errorf("warmup-depth %q = %d, want %d", tc.raw, ms.Options.WarmupDepth, tc.want)
		}
	}
}

// api-concurrency-*: an integer from 1 to 32, as the chart's ValidatingAdmissionPolicy accepts it.
func TestParseMountSettingsConcurrency(t *testing.T) {
	for _, tc := range []struct {
		raw  string
		want int // 0: refused
	}{
		{"1", 1},
		{"16", 16},
		{"032", 32},
		{"33", 0},
		{"0", 0},
		{"-4", 0},
		{"+4", 0},
		{"256", 0},
		{"four", 0},
		{"", 0},
	} {
		for key, got := range map[string]func(ms mountSettings) int{
			AnnotationConcurrencyList:     func(ms mountSettings) int { return ms.Options.ConcurrencyList },
			AnnotationConcurrencyUpload:   func(ms mountSettings) int { return ms.Options.ConcurrencyUpload },
			AnnotationConcurrencyDownload: func(ms mountSettings) int { return ms.Options.ConcurrencyDownload },
		} {
			ms, err := parseMountSettings(map[string]string{AnnotationUID: "1000", key: tc.raw})
			switch {
			case tc.want == 0 && err == nil:
				t.Errorf("%s %q accepted as %d", key, tc.raw, got(ms))
			case tc.want != 0 && (err != nil || got(ms) != tc.want):
				t.Errorf("%s %q = %d, %v; want %d", key, tc.raw, got(ms), err, tc.want)
			}
		}
	}
}
