# Write an event

[Create a document](document.go) and call `gobox.NewOutbox(tx).Produce` in
the same transaction. Both writes commit or roll back together.

[Run the migrations](../migrate-go/README.md) and create the example table.

```sql
CREATE TABLE public.documents (id uuid PRIMARY KEY DEFAULT gen_random_uuid());
```

The application needs `USAGE` on `public` and `INSERT` and `SELECT` on both tables.
For logical replication, [create the slot](../replication/README.md) before the first write.

Run from the repository root with your application's PostgreSQL URL.
Each run creates one document and one `document.created` event.

```sh
GOBOX_DATABASE_URL="$APP_URL" go run ./examples/outbox
```
