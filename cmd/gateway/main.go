package main

import (
	"log"
	"net/http"
	"net/http/httputil"
	"net/url"

	"vyshmarket/internal/api"
)

func main() {
	orders := proxy(api.Env("ORDERS_URL", "http://localhost:8081"))
	payments := proxy(api.Env("PAYMENTS_URL", "http://localhost:8082"))
	mux := http.NewServeMux()
	mux.Handle("/orders", orders)
	mux.Handle("/orders/", orders)
	mux.Handle("/accounts", payments)
	mux.Handle("/accounts/", payments)
	api.Serve(":8080", mux)
}

func proxy(address string) http.Handler {
	target, err := url.Parse(address)
	if err != nil {
		log.Fatal(err)
	}
	return httputil.NewSingleHostReverseProxy(target)
}
