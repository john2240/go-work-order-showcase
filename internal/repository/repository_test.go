package repository

import (
	"io/fs"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

func TestOpenAPIDocumentHasRequiredOperations(t *testing.T) {
	root := repositoryRoot(t)
	payload, err := os.ReadFile(filepath.Join(root, "api", "openapi.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	var document struct {
		OpenAPI string                    `yaml:"openapi"`
		Info    map[string]any            `yaml:"info"`
		Paths   map[string]map[string]any `yaml:"paths"`
	}
	if err := yaml.Unmarshal(payload, &document); err != nil {
		t.Fatalf("parse OpenAPI: %v", err)
	}
	if !strings.HasPrefix(document.OpenAPI, "3.1.") || document.Info["title"] == nil {
		t.Fatalf("unexpected OpenAPI metadata: version=%q info=%v", document.OpenAPI, document.Info)
	}
	required := map[string][]string{
		"/healthz":              {"get"},
		"/readyz":               {"get"},
		"/metrics":              {"get"},
		"/orders":               {"post"},
		"/orders/{id}":          {"get"},
		"/orders/{id}/assign":   {"post"},
		"/orders/{id}/accept":   {"post"},
		"/orders/{id}/start":    {"post"},
		"/orders/{id}/complete": {"post"},
		"/orders/{id}/review":   {"post"},
	}
	for path, methods := range required {
		for _, method := range methods {
			if document.Paths[path][method] == nil {
				t.Errorf("OpenAPI is missing %s %s", strings.ToUpper(method), path)
			}
		}
	}
}

func TestMarkdownLocalLinksExist(t *testing.T) {
	root := repositoryRoot(t)
	linkPattern := regexp.MustCompile(`\[[^]]*\]\(([^)]+)\)`)
	err := filepath.WalkDir(root, func(path string, entry fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if entry.IsDir() && (entry.Name() == ".git" || entry.Name() == "bin" || entry.Name() == "dist") {
			return filepath.SkipDir
		}
		if entry.IsDir() || filepath.Ext(path) != ".md" {
			return nil
		}
		payload, readErr := os.ReadFile(path)
		if readErr != nil {
			return readErr
		}
		for _, match := range linkPattern.FindAllStringSubmatch(string(payload), -1) {
			target := strings.Trim(match[1], "<>")
			if target == "" || strings.HasPrefix(target, "#") || strings.Contains(target, "://") || strings.HasPrefix(target, "mailto:") {
				continue
			}
			target = strings.SplitN(target, "#", 2)[0]
			decoded, decodeErr := url.PathUnescape(target)
			if decodeErr != nil {
				t.Errorf("%s contains invalid link %q: %v", path, target, decodeErr)
				continue
			}
			if _, statErr := os.Stat(filepath.Join(filepath.Dir(path), filepath.FromSlash(decoded))); statErr != nil {
				t.Errorf("%s links to missing local target %q", path, target)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

func repositoryRoot(t *testing.T) string {
	t.Helper()
	root, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatal(err)
	}
	return root
}
