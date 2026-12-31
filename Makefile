.PHONY: build test test-race cli

build: cli

cli:
	go build -o bin/seagull ./cmd/seagull
	go build -o bin/rpcgen ./cmd/rpcgen

test:
	go test -count=1 ./...

test-race:
	go test -race -count=1 ./...

# Run the same checks as CI from a checkout with its sibling modules.
.PHONY: verify
verify: cli
	go mod tidy -diff
	go vet ./...
	go test -count=1 ./...
	go test -race -count=1 ./...
