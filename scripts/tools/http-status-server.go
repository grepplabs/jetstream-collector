// Run a local HTTP server that always responds with a configurable status code.
// Example: go run scripts/tools/http-status-server.go -status-code 400 -addr 127.0.0.1:4319
package main

import (
	"flag"
	"fmt"
	"log"
	"net/http"
)

func main() {
	addr := flag.String("addr", "127.0.0.1:4319", "HTTP listen address")
	statusCode := flag.Int("status-code", http.StatusBadRequest, "HTTP response status code (100-599)")
	flag.Parse()

	if *statusCode < 100 || *statusCode > 599 {
		log.Fatalf("invalid status code %d: must be between 100 and 599", *statusCode)
	}

	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		log.Printf("%s %s -> %d", r.Method, r.URL.Path, *statusCode)
		w.WriteHeader(*statusCode)
		_, _ = fmt.Fprintf(w, "test response: %d %s\n", *statusCode, http.StatusText(*statusCode))
	})

	log.Printf("listening on http://%s, returning HTTP %d", *addr, *statusCode)
	log.Fatal(http.ListenAndServe(*addr, handler))
}
