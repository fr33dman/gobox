# Run migrations in Kubernetes

> [!WARNING]
> **Pin the image tag to the exact GoBoX version used by your application.**
> The image embeds its own migrations. A different tag can apply the wrong schema.

Replace `v1.2.3` with the version reported by `go list -m github.com/fr33dman/gobox`
in the application module. Set `GOBOX_DATABASE_URL` in the chosen manifest.

## PostgreSQL

Use a direct PostgreSQL connection or session pooling. The migration role
needs `CONNECT` on the database, `USAGE` and `CREATE` on the target schema
and ownership of existing outbox tables.

## Job

Run the [Job](job.yaml) once per release with `kubectl create` to generate a unique name.
Wait for success before deploying the application.

```sh
job=$(kubectl create -f examples/migrate-kubernetes/job.yaml -o name)
kubectl wait --for=condition=complete --timeout=10m "$job"
```

## Init container

Alternatively, copy `initContainers` from the [Deployment](init-container.yaml)
into your application's pod spec. Each pod waits for its migration command to succeed.
Concurrent runs use a PostgreSQL advisory lock.
