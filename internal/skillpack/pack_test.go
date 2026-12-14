package skillpack

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func TestValidateAndStageLocalPack(t *testing.T) {
	repo := t.TempDir()
	writeFile(t, filepath.Join(repo, "skills/local/skills/review/SKILL.md"), "---\nname: review\ndescription: Review PRs.\n---\n# Review\n")
	writeFile(t, filepath.Join(repo, "skills/local/skills/review/references/checklist.md"), "- check\n")
	writeFile(t, filepath.Join(repo, "skills/local/skills/unused/SKILL.md"), "---\nname: unused\ndescription: Unused.\n---\n")
	writeFile(t, filepath.Join(repo, "skills/local/LICENSE"), "MIT License\n")

	m, err := ParseManifest([]byte(`
version: 1
packs:
  - name: core-workflows
    image: ghcr.io/b0bby31/tars-skill-pack-core
    sources:
      - local: skills/local
        license: LICENSE
        paths:
          - skills/review
`))
	if err != nil {
		t.Fatalf("ParseManifest: %v", err)
	}
	out := t.TempDir()
	if err := Stage(context.Background(), repo, m, "core-workflows", out); err != nil {
		t.Fatalf("Stage: %v", err)
	}
	if _, err := os.Stat(filepath.Join(out, "skills/review/SKILL.md")); err != nil {
		t.Fatalf("missing staged SKILL.md: %v", err)
	}
	if _, err := os.Stat(filepath.Join(out, "skills/review/references/checklist.md")); err != nil {
		t.Fatalf("missing staged reference: %v", err)
	}
	if _, err := os.Stat(filepath.Join(out, "LICENSES/0-LICENSE")); err != nil {
		t.Fatalf("missing staged license: %v", err)
	}
	if _, err := os.Stat(filepath.Join(out, "skills/unused")); !os.IsNotExist(err) {
		t.Fatalf("unlisted skill was staged: %v", err)
	}
}

func TestValidateManifestErrors(t *testing.T) {
	repo := t.TempDir()
	writeFile(t, filepath.Join(repo, "skills/local/skills/bad-fm/SKILL.md"), "# Missing frontmatter\n")

	for name, yml := range map[string]string{
		"bad version": "version: 2\npacks:\n  - name: p\n    image: i\n    sources:\n      - local: skills/local\n        paths: [a]\n",
		"unpinned repo ref": `
version: 1
packs:
  - name: p
    image: i
    sources:
      - repo: https://github.com/example/skills.git
        ref: main
        paths: [skills/a]
`,
		"non-https repo": `
version: 1
packs:
  - name: p
    image: i
    sources:
      - repo: git://example.com/skills.git
        ref: 0123456789abcdef0123456789abcdef01234567
        paths: [skills/a]
`,
		"missing frontmatter": `
version: 1
packs:
  - name: p
    image: i
    sources:
      - local: skills/local
        paths: [skills/bad-fm]
`,
		"both local and repo": `
version: 1
packs:
  - name: p
    image: i
    sources:
      - local: skills/local
        repo: https://github.com/example/skills.git
        ref: 0123456789abcdef0123456789abcdef01234567
        paths: [skills/a]
`,
	} {
		m, err := ParseManifest([]byte(yml))
		if err != nil {
			continue
		}
		if err := Validate(repo, m); err == nil {
			t.Errorf("%s: expected validation error", name)
		}
	}
}

func TestStageRepoSkillPackManifest(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git binary not available")
	}
	repoRoot, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(filepath.Join(repoRoot, "skills/packs.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	m, err := ParseManifest(raw)
	if err != nil {
		t.Fatalf("ParseManifest skills/packs.yaml: %v", err)
	}
	if err := Validate(repoRoot, m); err != nil {
		t.Fatalf("Validate skills/packs.yaml: %v", err)
	}
	if len(m.Packs) == 0 || m.Packs[0].Name != "core-workflows" {
		t.Fatalf("unexpected packs: %+v", m.Packs)
	}
	out := t.TempDir()
	if err := Stage(context.Background(), repoRoot, m, "core-workflows", out); err != nil {
		t.Fatalf("Stage core-workflows: %v", err)
	}
	for _, want := range []string{
		"skills/verification-loop/SKILL.md",
		"skills/security-review/SKILL.md",
		"skills/tdd-workflow/SKILL.md",
		"skills/planning/SKILL.md",
	} {
		if _, err := os.Stat(filepath.Join(out, want)); err != nil {
			t.Errorf("missing staged %s: %v", want, err)
		}
	}
}

func TestValidateSkillFrontmatter(t *testing.T) {
	if err := ValidateSkillFrontmatter([]byte("---\nname: ok\ndescription: works\n---\n")); err != nil {
		t.Fatalf("valid frontmatter rejected: %v", err)
	}
	for _, bad := range []string{
		"# no frontmatter",
		"---\nname: ok\n",
		"---\nname: \"\"\ndescription: d\n---\n",
		"---\nname: ok\n---\n",
	} {
		if err := ValidateSkillFrontmatter([]byte(bad)); err == nil {
			t.Errorf("accepted invalid frontmatter %q", bad)
		}
	}
}

func writeFile(t *testing.T, path, content string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(strings.ReplaceAll(content, "\r\n", "\n")), 0o644); err != nil {
		t.Fatal(err)
	}
}
