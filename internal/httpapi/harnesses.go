package httpapi

import (
	"bytes"
	"encoding/json"
	"net/http"

	"github.com/b0bby31/tars/internal/engine"
	"github.com/b0bby31/tars/pkg/api"
)

func (s *Server) listHarnesses(w http.ResponseWriter, r *http.Request) error {
	out, err := s.Harnesses.List(r.Context())
	if err != nil {
		return err
	}
	writeJSON(w, http.StatusOK, out)
	return nil
}

func (s *Server) loginHarness(w http.ResponseWriter, r *http.Request) error {
	w.Header().Set("Cache-Control", "no-store")
	body, err := readBody(w, r)
	if err != nil {
		return err
	}
	var req api.HarnessLoginRequest
	if err := decodeObject(body, &req); err != nil {
		return err
	}
	status, resp, err := s.Harnesses.Login(r.Context(), r.PathValue("harness"), req)
	if err != nil {
		return err
	}
	writeJSON(w, status, resp)
	return nil
}

func (s *Server) completeHarnessLogin(w http.ResponseWriter, r *http.Request) error {
	w.Header().Set("Cache-Control", "no-store")
	body, err := readBody(w, r)
	if err != nil {
		return err
	}
	var req api.HarnessLoginCompleteRequest
	if err := decodeObject(body, &req); err != nil {
		return err
	}
	resp, err := s.Harnesses.CompleteLogin(r.Context(), r.PathValue("harness"), r.PathValue("loginId"), req)
	if err != nil {
		return err
	}
	writeJSON(w, http.StatusOK, resp)
	return nil
}

func (s *Server) logoutHarness(w http.ResponseWriter, r *http.Request) error {
	if err := s.Harnesses.Logout(r.Context(), r.PathValue("harness")); err != nil {
		return err
	}
	w.WriteHeader(http.StatusNoContent)
	return nil
}

func (s *Server) refreshHarnessModels(w http.ResponseWriter, r *http.Request) error {
	resp, err := s.Harnesses.RefreshModels(r.Context(), r.PathValue("harness"))
	if err != nil {
		return err
	}
	writeJSON(w, http.StatusOK, resp)
	return nil
}

func decodeObject(body []byte, dst any) error {
	trimmed := bytes.TrimSpace(body)
	if len(trimmed) == 0 || !json.Valid(trimmed) {
		return engine.Errorf(http.StatusBadRequest, api.CodeInvalidInput, "the request body is not valid JSON")
	}
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(trimmed, &raw); err != nil || raw == nil {
		return invalid("the request body must be a JSON object")
	}
	if err := json.Unmarshal(trimmed, dst); err != nil {
		return invalid("the request body is not valid: %v", err)
	}
	return nil
}
