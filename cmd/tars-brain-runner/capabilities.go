package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"slices"

	"github.com/b0bby31/tars/pkg/contract"
)

// agy permission rules for local and web tools. Denying them confines the
// Brain to the tools its MCP servers expose (the sandbox, i.e. Hands).
var (
	agyLocalToolDenyRules = []string{"command(*)", "read_file(*)", "write_file(*)"}
	agyWebToolDenyRules   = []string{"read_url(*)", "execute_url(*)", "download_url(*)"}
)

// buildAgySettings renders the agy settings.json for this task: the image's
// base settings (if present) with the task's capabilities.json applied.
//
// Capabilities can only tighten the base settings: deny rules are added, never
// removed; slash commands can be disabled, never re-enabled. The allow list is
// replaced by capabilities.allowedTools when it is non-empty, because the
// allowlist is the per-profile part of the contract.
func buildAgySettings(baseSettingsPath, capabilitiesPath string) ([]byte, error) {
	settings := map[string]any{}
	if baseSettingsPath != "" {
		raw, err := os.ReadFile(baseSettingsPath)
		switch {
		case err == nil:
			if err := json.Unmarshal(raw, &settings); err != nil {
				return nil, fmt.Errorf("parse base settings %s: %w", baseSettingsPath, err)
			}
			if settings == nil {
				return nil, fmt.Errorf("base settings %s must be a JSON object", baseSettingsPath)
			}
		case errors.Is(err, os.ErrNotExist):
		default:
			return nil, fmt.Errorf("read base settings %s: %w", baseSettingsPath, err)
		}
	}
	// agy rejects keys it does not know, such as editor schema hints.
	delete(settings, "$schema")

	raw, err := os.ReadFile(capabilitiesPath)
	switch {
	case err == nil:
		var caps contract.Capabilities
		dec := json.NewDecoder(bytes.NewReader(raw))
		dec.DisallowUnknownFields()
		if err := dec.Decode(&caps); err != nil {
			return nil, fmt.Errorf("parse %s: %w", contract.CapabilitiesFile, err)
		}
		if err := caps.Validate(); err != nil {
			return nil, fmt.Errorf("validate %s: %w", contract.CapabilitiesFile, err)
		}
		if err := applyCapabilities(settings, caps); err != nil {
			return nil, err
		}
	case errors.Is(err, os.ErrNotExist):
		// Older orchestrators do not write capabilities.json; keep base settings.
	default:
		return nil, fmt.Errorf("read %s: %w", capabilitiesPath, err)
	}

	return json.MarshalIndent(settings, "", "  ")
}

func applyCapabilities(settings map[string]any, caps contract.Capabilities) error {
	perms := map[string]any{}
	if existing, ok := settings["permissions"]; ok {
		m, ok := existing.(map[string]any)
		if !ok {
			return errors.New("base settings: permissions must be an object")
		}
		perms = m
	}

	deny, err := stringList(perms["deny"])
	if err != nil {
		return fmt.Errorf("base settings: permissions.deny: %w", err)
	}
	if caps.DisableLocalTools {
		deny = appendMissing(deny, agyLocalToolDenyRules...)
	}
	if caps.DisableWebTools {
		deny = appendMissing(deny, agyWebToolDenyRules...)
	}
	if len(deny) > 0 {
		perms["deny"] = deny
	}

	if len(caps.AllowedTools) > 0 {
		perms["allow"] = slices.Clone(caps.AllowedTools)
	}
	settings["permissions"] = perms

	if caps.DisableSlashCommands {
		settings["disableSlashCommands"] = true
	}
	return nil
}

func stringList(v any) ([]string, error) {
	if v == nil {
		return nil, nil
	}
	items, ok := v.([]any)
	if !ok {
		return nil, errors.New("must be a list of strings")
	}
	out := make([]string, 0, len(items))
	for _, item := range items {
		s, ok := item.(string)
		if !ok {
			return nil, errors.New("must be a list of strings")
		}
		out = append(out, s)
	}
	return out, nil
}

func appendMissing(list []string, items ...string) []string {
	for _, item := range items {
		if !slices.Contains(list, item) {
			list = append(list, item)
		}
	}
	return list
}
