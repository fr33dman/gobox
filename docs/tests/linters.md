# Static checks

| Command | Checks |
| --- | --- |
| `make lint` | Formatting, package boundaries and code quality using [golangci-lint](../../golangci-lint.yaml) |
| `make vet` | Go diagnostics with the `integration` and `e2e` build tags |
| `make apidiff` | Public Go API compatibility with a local Git revision |
| `make govulncheck` | Reachable vulnerabilities in application and test code |

Use golangci-lint v2.16.0 with Go 1.27.5. The Go checks default to
`GOTOOLCHAIN=go1.27.5+auto`. Go may download pinned tools. The vulnerability
check also reads the public Go vulnerability database.

## API baseline

[apidiff](../../scripts/tests/apidiff.sh) compares the working tree with `API_BASE`,
including uncommitted edits and excluding internal packages. The default is
`d6d271d`. Fetch the baseline first in a shallow clone.

```sh
make apidiff API_BASE=HEAD
```
