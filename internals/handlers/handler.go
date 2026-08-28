package handler

import (
	"encoding/json"
	"net/http"

	"github.com/sakamoto-max/diablod/internals/domain/dto"
)

type Handler struct {
	DaemonChan chan dto.Http
}

func New(DeamonChan chan dto.Http) *Handler {
	return &Handler{
		DaemonChan: DeamonChan,
	}
}

func (h *Handler) Status(w http.ResponseWriter, r *http.Request) {

	h.DaemonChan <- dto.Http{
		Operation: "status",
	}

	daemonResp := <-h.DaemonChan

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	json.NewEncoder(w).Encode(daemonResp.Status)
}

func (h *Handler) Watch(w http.ResponseWriter, r *http.Request) {

	var input dto.Http

	json.NewDecoder(r.Body).Decode(&input)

	h.DaemonChan <- input

	daemonResp := <-h.DaemonChan

	resp := map[string]string{
		"response": daemonResp.Response,
		"id":       daemonResp.Id,
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	json.NewEncoder(w).Encode(resp)
}

func (h *Handler) Unwatch(w http.ResponseWriter, r *http.Request) {

	var input dto.Http

	json.NewDecoder(r.Body).Decode(&input)

	h.DaemonChan <- input

	daemonResp := <-h.DaemonChan

	resp := map[string]string{
		"response": daemonResp.Response,
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	json.NewEncoder(w).Encode(resp)
}

func (h *Handler) Target(w http.ResponseWriter, r *http.Request) {
	var input dto.Http

	json.NewDecoder(r.Body).Decode(&input)

	h.DaemonChan <- input

	daemonResp := <-h.DaemonChan

	resp := map[string]string{
		"response": daemonResp.Response,
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	json.NewEncoder(w).Encode(resp)
}

func (h *Handler) Id(w http.ResponseWriter, r *http.Request) {
	var input dto.Http
	json.NewDecoder(r.Body).Decode(&input)

	h.DaemonChan <- input

	daemonResp := <-h.DaemonChan
	resp := map[string]string{
		"response": daemonResp.Response,
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	json.NewEncoder(w).Encode(resp)
}

func (h *Handler) Sync(w http.ResponseWriter, r *http.Request) {
	var input dto.Http

	json.NewDecoder(r.Body).Decode(&input)

	h.DaemonChan <- input

	daemonResp := <-h.DaemonChan
	resp := map[string]string{
		"response": daemonResp.Response,
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	json.NewEncoder(w).Encode(resp)

}
