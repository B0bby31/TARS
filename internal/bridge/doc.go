// Package bridge translates between ACP and AG-UI: session updates to events,
// message history to prompts, permission requests to interrupts.
//
// This file set holds the AG-UI side, which every agent link shares: Open
// tracks what a run has left open so any writer can close it in order, and
// Conversation derives the canonical message list from the event stream
// exactly as an AG-UI client does.
package bridge
