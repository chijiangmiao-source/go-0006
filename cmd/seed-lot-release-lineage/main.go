package main

import (
	"context"
	"log"
	"net/http"
	"os"

	"seed-lot-release-lineage/internal/api"
	"seed-lot-release-lineage/internal/store"
)

func main() {
	addr := os.Getenv("SEED_LOT_HTTP_ADDR")
	if addr == "" {
		addr = ":8080"
	}
	dbPath := os.Getenv("SEED_LOT_DB")
	if dbPath == "" {
		dbPath = "seed-lot-release-lineage.db"
	}
	ctx := context.Background()
	repo, err := store.OpenSQLite(ctx, dbPath)
	if err != nil {
		log.Fatal(err)
	}
	defer repo.Close()
	server, err := api.NewServerWithRepository(ctx, nil, nil, repo, nil)
	if err != nil {
		log.Fatal(err)
	}
	log.Printf("seed lot release service listening on %s", addr)
	if err := http.ListenAndServe(addr, server.Routes()); err != nil {
		log.Fatal(err)
	}
}
