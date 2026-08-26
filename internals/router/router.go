package router

import (
	"github.com/go-chi/chi/v5"
	handler "github.com/sakamoto-max/diablod/internals/handlers"
)

func New(handler *handler.Handler) *chi.Mux {
	r := chi.NewRouter()

	r.Get("/status", handler.Status)
	r.Post("/watch", handler.Watch)
	r.Post("/unwatch", handler.Unwatch)
	r.Post("/target", handler.Target)
	r.Post("/id", handler.Id)
	r.Post("/sync", handler.Sync)

	return r
}
