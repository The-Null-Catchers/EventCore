package main

import (
	"embed"
	"io/fs"
	"net/http"
)

//go:embed console/*.html console/*.css console/*.js
var consoleFiles embed.FS

func withConsole(api http.Handler) http.Handler {
	assets, err := fs.Sub(consoleFiles, "console")
	if err != nil {
		panic(err)
	}
	files := http.StripPrefix("/console/", http.FileServer(http.FS(assets)))
	mux := http.NewServeMux()
	mux.HandleFunc("GET /{$}", func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "/console/", http.StatusTemporaryRedirect)
	})
	mux.HandleFunc("GET /console/{asset...}", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Security-Policy", "default-src 'none'; script-src 'self'; style-src 'self'; connect-src 'self'; img-src 'self'; form-action 'self'; base-uri 'none'; frame-ancestors 'none'")
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.Header().Set("Referrer-Policy", "no-referrer")
		w.Header().Set("Cache-Control", "no-cache")
		files.ServeHTTP(w, r)
	})
	mux.Handle("/", api)
	return mux
}
