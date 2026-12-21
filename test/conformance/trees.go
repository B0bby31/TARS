package conformance

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"

	"github.com/b0bby31/tars/internal/fakeharness"
	"github.com/b0bby31/tars/pkg/agui"
	"github.com/b0bby31/tars/pkg/api"
)

func init() {
	register(
		Check{Name: "trees/single", Needs: all(needsSessions, needsSessionTrees), Run: checkTreeOfOne},
		Check{Name: "trees/spawn", Needs: all(needsSessions, needsScripted, needsSessionTrees), Run: checkTreeSpawn},
	)
}

func (e *Env) tree(ctx context.Context, thread string) (api.SessionTreeNode, error) {
	var node api.SessionTreeNode
	res, err := e.Get(ctx, "/v1/sessions/"+thread+"/tree")
	if err := expectStatus(res, err, http.StatusOK); err != nil {
		return node, err
	}
	return node, res.Decode(&node)
}

// checkTreeOfOne: a session without children is a tree of one, and an
// unknown session has none.
func checkTreeOfOne(ctx context.Context, e *Env) error {
	var p problems
	thread := newID("tree")
	defer e.closeSession(ctx, thread)
	if _, err := e.submit(ctx, runInput(thread, "r1", []any{userMessage("u1", say("x"))}, nil)); err != nil {
		return err
	}
	node, err := e.tree(ctx, thread)
	if err != nil {
		return err
	}
	if node.Session.SessionID != thread || node.Session.Depth != 0 || node.Session.ParentSessionID != nil || len(node.Children) != 0 {
		p.addf("the tree of a session without children is %+v", node)
	}
	res, err := e.Get(ctx, "/v1/sessions/"+newID("nobody")+"/tree")
	if err := expectError(res, err, http.StatusNotFound, api.CodeNotFound); err != nil {
		p.addf("the tree of an unknown session: %v", err)
	}
	return p.err()
}

// checkTreeSpawn: an agent whose profile allows it spawns two children
// through the control plane and waits for them. The children are ordinary
// sessions beneath their parent, and close with it.
func checkTreeSpawn(ctx context.Context, e *Env) error {
	var p problems
	profiles, err := listAll(ctx, e, "/v1/profiles", 0, func(res *Response) ([]api.Profile, string, error) {
		var list api.ProfileList
		err := res.Decode(&list)
		return list.Items, list.NextCursor, err
	})
	if err != nil {
		return err
	}
	var lead *api.Profile
	for i, profile := range profiles {
		o := profile.Orchestration
		if profile.Runnable && o.AllowSpawn && len(o.AllowedChildProfiles) > 0 && (o.MaxChildren == 0 || o.MaxChildren >= 2) {
			lead = &profiles[i]
			break
		}
	}
	if lead == nil {
		return nil // no profile here delegates
	}
	child := lead.Orchestration.AllowedChildProfiles[0]
	spawn := func(id, word string) fakeharness.Step {
		args, _ := json.Marshal(object{"profile": child, "prompt": say(word)})
		return fakeharness.Step{CallTool: &fakeharness.MCPCall{ID: id, Server: "tars", Tool: "spawn_session", Args: args}}
	}
	thread := newID("lead")
	defer e.closeSession(ctx, thread)
	events, err := e.runStream(ctx, runInput(thread, "r1", []any{userMessage("u1", script(
		spawn("spawn-1", "one"), spawn("spawn-2", "two"),
		fakeharness.Step{CallTool: &fakeharness.MCPCall{ID: "wait", Server: "tars", Tool: "wait_for_runs", Args: json.RawMessage(`{"timeoutSeconds":60}`)}},
		fakeharness.Step{Say: "reported"},
	))}, object{"profile": lead.Name}))
	if err != nil {
		return err
	}
	if last := events[len(events)-1]; last.Type != agui.EventTypeRunFinished || text(events) != "reported" {
		return fmt.Errorf("the parent's run ended with %s, said %q", last.Type, text(events))
	}
	results := map[string]string{}
	for _, ev := range events {
		if ev.Type == agui.EventTypeToolCallResult {
			results[ev.str("toolCallId")] = ev.str("content")
		}
	}
	var waited struct {
		Done bool `json:"done"`
		Runs []struct {
			SessionID string   `json:"sessionId"`
			Run       *api.Run `json:"run"`
		} `json:"runs"`
	}
	if err := json.Unmarshal([]byte(results["wait"]), &waited); err != nil {
		return fmt.Errorf("wait_for_runs answered %q: %w", truncate([]byte(results["wait"])), err)
	}
	if !waited.Done || len(waited.Runs) != 2 {
		p.addf("wait_for_runs answered %s", truncate([]byte(results["wait"])))
	}
	for _, r := range waited.Runs {
		if r.Run == nil || r.Run.Status != api.RunStatusSucceeded {
			p.addf("child %s was waited for but its run is %+v", r.SessionID, r.Run)
		}
	}

	node, err := e.tree(ctx, thread)
	if err != nil {
		return err
	}
	if len(node.Children) != 2 {
		return fmt.Errorf("the tree has %d children, want 2", len(node.Children))
	}
	for _, c := range node.Children {
		s := c.Session
		if s.ParentSessionID == nil || *s.ParentSessionID != thread || s.Depth != 1 || s.Profile != child || len(c.Children) != 0 {
			p.addf("child %s: parent %v, depth %d, profile %s, %d children", s.SessionID, s.ParentSessionID, s.Depth, s.Profile, len(c.Children))
		}
		// A child is a session like any other.
		if got, err := e.session(ctx, s.SessionID); err != nil {
			p.add(err)
		} else if got.ParentSessionID == nil || *got.ParentSessionID != thread {
			p.addf("GET of child %s does not name its parent", s.SessionID)
		}
		if messages, err := e.history(ctx, s.SessionID); err != nil || len(messages) < 2 {
			p.addf("the history of child %s: %d messages, %v", s.SessionID, len(messages), err)
		}
	}
	var listed api.SessionList
	res, err := e.Get(ctx, "/v1/sessions?parentSessionId="+thread+"&depth=1")
	if err := expectStatus(res, err, http.StatusOK); err != nil {
		return err
	}
	if err := res.Decode(&listed); err != nil {
		return err
	}
	if len(listed.Items) != 2 {
		p.addf("?parentSessionId lists %d sessions, want 2", len(listed.Items))
	}
	res, err = e.Get(ctx, "/v1/sessions?parentSessionId="+thread+"&depth=0")
	if err := expectStatus(res, err, http.StatusOK); err == nil {
		if err := res.Decode(&listed); err == nil && len(listed.Items) != 0 {
			p.addf("?parentSessionId&depth=0 lists %d sessions, want none", len(listed.Items))
		}
	}

	// Closing the parent closes the children.
	res, err = e.Do(ctx, http.MethodPost, "/v1/sessions/"+thread+"/close", nil)
	if err := expectStatus(res, err, http.StatusOK); err != nil {
		return err
	}
	for _, c := range node.Children {
		if _, err := e.sessionStatus(ctx, c.Session.SessionID, api.SessionStatusClosed); err != nil {
			p.addf("child after its parent closed: %v", err)
		}
	}
	if after, err := e.tree(ctx, thread); err != nil || len(after.Children) != 2 {
		p.addf("the tree of a closed parent: %d children, %v", len(after.Children), err)
	}
	return p.err()
}
