package main

import (
	"context"
	"crud-nats-app/internal/handlers"
	"database/sql"
	"log"
	"net/http"

	_ "github.com/lib/pq"
	"github.com/nats-io/nats.go"
	"github.com/redis/go-redis/v9"
)

func main() {

	ctx := context.Background()

	// PostgreSQL
	db, err := sql.Open(
		"postgres",
		"host=localhost user=postgres password=postgres123 dbname=testdb sslmode=disable",
	)
	if err != nil {
		log.Fatal(err)
	}

	if err = db.Ping(); err != nil {
		log.Fatal(err)
	}

	log.Println("Postgres connected")

	// Redis
	rdb := redis.NewClient(&redis.Options{
		Addr: "localhost:6379",
	})

	if err = rdb.Ping(ctx).Err(); err != nil {
		log.Fatal(err)
	}

	log.Println("Redis connected")

	// NATS
	nc, err := nats.Connect(nats.DefaultURL)
	if err != nil {
		log.Fatal(err)
	}

	log.Println("NATS connected")

	// Create handler struct
	h := handlers.NewHandler(db, rdb, nc, ctx)

	// Routes
	http.HandleFunc("/users", h.UsersHandler)
	http.HandleFunc("/users/", h.UserHandler)

	log.Println("Server running on :8080")

	log.Fatal(http.ListenAndServe(":8080", nil))
}
