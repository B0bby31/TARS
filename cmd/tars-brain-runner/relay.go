package main

import "github.com/b0bby31/tars/internal/relay"

// runRelay attaches to the orchestrator and runs the harness given after
// "--". See relay.Main for its environment.
func runRelay(args []string) error { return relay.Main(args) }
