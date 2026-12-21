package conformance

import (
	"context"
	"net/http"
	"slices"

	"github.com/b0bby31/tars/pkg/api"
)

func init() {
	register(Check{Name: "views/list", Needs: all(needsSessions, needsLiveViews), Run: checkViewList})
}

// checkViewList: a session's views are a list without credentials, of
// kinds the backend advertises and never interactive; a token is minted
// for a view that exists and for nothing else.
func checkViewList(ctx context.Context, e *Env) error {
	var p problems
	thread := newID("view")
	defer e.closeSession(ctx, thread)
	if _, err := e.submit(ctx, runInput(thread, "r1", []any{userMessage("u1", "hello")}, nil)); err != nil {
		return err
	}
	res, err := e.Get(ctx, "/v1/sessions/"+thread+"/views")
	if err := expectStatus(res, err, http.StatusOK); err != nil {
		return err
	}
	var list api.LiveViewList
	if err := res.Decode(&list); err != nil {
		return err
	}
	for _, v := range list.Items {
		if v.SessionID != thread || v.Interactive || !slices.Contains(e.Caps.Capabilities.LiveViews, v.Kind) {
			p.addf("view %+v: not this session's, interactive, or of a kind that is not advertised", v)
		}
		res, err := e.Do(ctx, http.MethodPost, "/v1/sessions/"+thread+"/views/"+v.ViewID+"/token", nil)
		if err := expectStatus(res, err, http.StatusOK); err != nil {
			p.addf("a token for view %s: %v", v.ViewID, err)
			continue
		}
		var token api.LiveViewToken
		if err := res.Decode(&token); err != nil {
			return err
		}
		if token.ViewID != v.ViewID || token.Token == "" || res.Header.Get("Cache-Control") != "no-store" {
			p.addf("the token for view %s: viewId %q, Cache-Control %q", v.ViewID, token.ViewID, res.Header.Get("Cache-Control"))
		}
	}
	res, err = e.Do(ctx, http.MethodPost, "/v1/sessions/"+thread+"/views/"+newID("vw")+"/token", nil)
	if err := expectError(res, err, http.StatusNotFound, api.CodeNotFound); err != nil {
		p.addf("a token for an unknown view: %v", err)
	}
	res, err = e.Get(ctx, "/v1/sessions/"+newID("nobody")+"/views")
	if err := expectError(res, err, http.StatusNotFound, api.CodeNotFound); err != nil {
		p.addf("the views of an unknown session: %v", err)
	}
	return p.err()
}
