package conformance

import (
	"context"
	"net/http"

	"github.com/b0bby31/tars/pkg/api"
)

func init() {
	register(Check{Name: "artifacts/list", Needs: all(needsSessions, needsArtifacts), Run: checkArtifactList})
}

// checkArtifactList: a session's artifacts are a list, empty until it
// publishes one; what does not exist is not found. Publishing is the
// agent's to do, so the suite cannot make one.
func checkArtifactList(ctx context.Context, e *Env) error {
	var p problems
	thread := newID("art")
	defer e.closeSession(ctx, thread)
	if _, err := e.submit(ctx, runInput(thread, "r1", []any{userMessage("u1", "hello")}, nil)); err != nil {
		return err
	}
	res, err := e.Get(ctx, "/v1/sessions/"+thread+"/artifacts")
	if err := expectStatus(res, err, http.StatusOK); err != nil {
		return err
	}
	var list api.ArtifactList
	if err := res.Decode(&list); err != nil {
		return err
	}
	for _, a := range list.Items {
		if a.SessionID != thread || a.DownloadURL != "/v1/sessions/"+thread+"/artifacts/"+a.ArtifactID {
			p.addf("artifact %+v does not belong to the session it is listed under", a)
		}
	}
	res, err = e.Get(ctx, "/v1/sessions/"+thread+"/artifacts/"+newID("art"))
	if err := expectError(res, err, http.StatusNotFound, api.CodeNotFound); err != nil {
		p.addf("an unknown artifact: %v", err)
	}
	res, err = e.Get(ctx, "/v1/sessions/"+newID("nobody")+"/artifacts")
	if err := expectError(res, err, http.StatusNotFound, api.CodeNotFound); err != nil {
		p.addf("the artifacts of an unknown session: %v", err)
	}
	return p.err()
}
