# Tests

From the repository root, run the full suite with Go, golangci-lint v2
and Docker Compose v2 installed.

```sh
make tests
```

Checks run in order and stop at the first failure.

| Stage | Commands |
| --- | --- |
| [Static checks](linters.md) | `make lint`, `make vet`, `make apidiff`, `make govulncheck` |
| [Unit](unit.md) | `make unit` |
| [Integration](integration.md) | `make integration` |
| [End-to-end](e2e.md) | `make e2e` |

Integration and E2E use isolated Compose projects and remove their volumes
on exit. [Dashboard tests](unit.md#benchmark-reports) run separately.
