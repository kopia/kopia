package wcmatch

import (
	"fmt"
	"testing"
)

// benchRules is a representative ignore file mixing unanchored names, anchored paths and '**' globs.
var benchRules = []string{
	"node_modules",
	".git",
	"__pycache__",
	"*.pyc",
	"*.o",
	"*.tmp",
	"*.swp",
	"*~",
	".DS_Store",
	"Thumbs.db",
	"target/",
	"build/",
	"dist/",
	".venv/",
	".tox/",
	".gradle/",
	".terraform/",
	"bazel-*",
	"/home/.cache",
	"/home/.npm",
	"/home/.cargo/registry",
	"/home/.rustup",
	"/home/.local/share/Trash",
	"/home/.config/*/Cache",
	"/home/.config/*/GPUCache",
	"/home/.mozilla/firefox/*/cache2",
	"/home/Downloads/**/*.iso",
	"/home/.app/**/*.sqlite*",
	"/var/tmp",
	"/var/cache/**",
	"/var/log/**/*.gz",
	"**/logs/*.log",
	"**/.idea/workspace.xml",
	"**/coverage/**",
	"**/*.egg-info/",
	"!/home/.cache/keep",
	"!**/important.log",
}

// benchPaths returns deterministic directory-walk-like paths of varying depth, roughly 2% of which hit a rule.
func benchPaths() []string {
	segments := []string{
		"home", "src", "projects", "repo", "pkg", "internal", "lib", "app", "components", "utils",
		"documents", "photos", "2024", "archive", "data", "models", "test", "fixtures", "assets", "vendor",
	}
	leaves := []string{
		"main.go", "README.md", "index.js", "photo.jpg", "report.pdf", "data.csv", "config.yaml",
		"module.py", "notes.txt", "Makefile", "image.png", "archive.tar", "schema.sql", "styles.css",
	}

	var paths []string

	for i := range 2000 {
		depth := 3 + i%10
		p := ""

		for d := range depth {
			p += "/" + segments[(i*7+d*13)%len(segments)]
		}

		switch i % 50 {
		case 0:
			p += "/node_modules"
		case 1:
			p = "/home/.app/state/db.sqlite-wal"
		default:
			p += fmt.Sprintf("/%d-%s", i, leaves[i%len(leaves)])
		}

		paths = append(paths, p)
	}

	return paths
}

func BenchmarkMatchRuleSet(b *testing.B) {
	var matchers []*WildcardMatcher

	for _, r := range benchRules {
		m, err := NewWildcardMatcher(r)
		if err != nil {
			b.Fatal(err)
		}

		matchers = append(matchers, m)
	}

	paths := benchPaths()

	b.ReportAllocs()
	b.ResetTimer()

	for i := range b.N {
		p := paths[i%len(paths)]
		ignored := false

		// Mirror how ignorefs evaluates a rule list: positive rules until ignored, then only negated ones.
		for _, m := range matchers {
			if ignored == m.Negated() {
				ignored = m.Match(p, false)
			}
		}
	}
}
