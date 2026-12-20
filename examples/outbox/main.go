// Command outbox saves a document and its creation event in one transaction.
package main

import (
	"context"
	"log"
	"os"

	"github.com/jackc/pgx/v5/pgxpool"
)

func main() {
	dsn := os.Getenv("GOBOX_DATABASE_URL")
	if dsn == "" {
		log.Fatal("set GOBOX_DATABASE_URL")
	}

	ctx := context.Background()
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		log.Fatal(err)
	}

	err = createDocument(ctx, pool)
	pool.Close()

	if err != nil {
		log.Fatal(err)
	}
}
