// Command tars-skillpack validates skills/packs.yaml and stages pinned local or
// upstream skill packs for packaging as immutable OCI ImageVolume artifacts.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"github.com/b0bby31/tars/internal/skillpack"
)

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: tars-skillpack <validate|list|stage> [flags]")
		os.Exit(2)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	var err error
	switch os.Args[1] {
	case "validate":
		err = runValidate(os.Args[2:])
	case "list":
		err = runList(os.Args[2:])
	case "stage":
		err = runStage(ctx, os.Args[2:])
	default:
		err = fmt.Errorf("unknown subcommand %q (expected validate, list, or stage)", os.Args[1])
	}
	if err != nil {
		fmt.Fprintf(os.Stderr, "tars-skillpack %s: %v\n", os.Args[1], err)
		os.Exit(1)
	}
}

func loadManifest(manifestPath string) (skillpack.Manifest, error) {
	raw, err := os.ReadFile(manifestPath)
	if err != nil {
		return skillpack.Manifest{}, err
	}
	return skillpack.ParseManifest(raw)
}

func runValidate(args []string) error {
	fs := flag.NewFlagSet("validate", flag.ContinueOnError)
	manifestPath := fs.String("manifest", "skills/packs.yaml", "path to packs.yaml")
	root := fs.String("root", ".", "repository root")
	if err := fs.Parse(args); err != nil {
		return err
	}
	m, err := loadManifest(*manifestPath)
	if err != nil {
		return err
	}
	if err := skillpack.Validate(*root, m); err != nil {
		return err
	}
	fmt.Printf("Validated %s (%d pack(s))\n", *manifestPath, len(m.Packs))
	return nil
}

func runList(args []string) error {
	fs := flag.NewFlagSet("list", flag.ContinueOnError)
	manifestPath := fs.String("manifest", "skills/packs.yaml", "path to packs.yaml")
	root := fs.String("root", ".", "repository root")
	if err := fs.Parse(args); err != nil {
		return err
	}
	m, err := loadManifest(*manifestPath)
	if err != nil {
		return err
	}
	if err := skillpack.Validate(*root, m); err != nil {
		return err
	}
	type entry struct {
		Name  string `json:"name"`
		Image string `json:"image"`
	}
	out := make([]entry, 0, len(m.Packs))
	for _, p := range m.Packs {
		out = append(out, entry{Name: p.Name, Image: p.Image})
	}
	return json.NewEncoder(os.Stdout).Encode(out)
}

func runStage(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("stage", flag.ContinueOnError)
	manifestPath := fs.String("manifest", "skills/packs.yaml", "path to packs.yaml")
	root := fs.String("root", ".", "repository root")
	packName := fs.String("pack", "", "pack name to stage")
	outDir := fs.String("out", "", "output directory for staged files")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *packName == "" || *outDir == "" {
		return errors.New("--pack and --out are required")
	}
	m, err := loadManifest(*manifestPath)
	if err != nil {
		return err
	}
	return skillpack.Stage(ctx, *root, m, *packName, *outDir)
}
