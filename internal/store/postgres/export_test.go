package postgres

import "time"

// SetPruneBatches shrinks the prune batches for a test and returns the undo.
func SetPruneBatches(sessions, rows int) func() {
	s, r := pruneSessionBatch, pruneRowBatch
	pruneSessionBatch, pruneRowBatch = sessions, rows
	return func() { pruneSessionBatch, pruneRowBatch = s, r }
}

// ListenBackoff exposes listenBackoff.
func ListenBackoff(failures int) time.Duration { return listenBackoff(failures) }
