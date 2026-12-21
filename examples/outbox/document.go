package main

import (
	"context"
	"fmt"

	"github.com/fr33dman/gobox"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

func createDocument(ctx context.Context, pool *pgxpool.Pool) error {
	err := pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		var id string
		err := tx.QueryRow(ctx, "INSERT INTO public.documents DEFAULT VALUES RETURNING id::text").Scan(&id)
		if err != nil {
			return fmt.Errorf("insert document: %w", err)
		}

		_, err = gobox.NewOutbox(tx).Produce(ctx, gobox.Event{
			AggregateType: "documents",
			AggregateId:   id,
			EventType:     "document.created",
			Payload:       fmt.Sprintf(`{"id":"%s"}`, id),
		})

		return err
	})
	if err != nil {
		return fmt.Errorf("create document: %w", err)
	}

	return nil
}
