# Contributing

Small fixes can go straight to a pull request. For changes to the public
API, schema or delivery guarantees, discuss the proposal in an [issue](https://github.com/Fr33dman/gobox/issues) first.

## Report a bug

Include the GoBoX revision, Go and service versions, relay mode, steps to
reproduce, expected behavior and actual result. Remove credentials from logs.

## Prepare a pull request

1. Keep the change focused and follow the [coding style](style.md).
2. Cover new behavior with tests. For a bug, add a regression test.
3. After SQL changes, run `make gen` with sqlc and include the generated files.
   After dependency changes, run `go mod tidy`.
4. Update affected docs and run [`make tests`](../tests/tests.md). All checks must pass.

Describe the problem, the fix and how you verified it. Link the issue if
there is one. Call out compatibility changes and migration steps.
