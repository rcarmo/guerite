# Guerite

The Go module is at the repository root. Put the entry point in `cmd/guerite`, implementation packages in `internal`, and data-only test fixtures beside their tests in `testdata`. Use `gofmt` and run `make check race` before submitting changes. Tests must not use a real Docker socket.
