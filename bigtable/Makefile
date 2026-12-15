# dev_build_prefixed_version has the format "bigtable/<dev_version>"
dev_build_prefixed_version=$(shell git describe --tags --always --match 'bigtable/*' --dirty)
# dev_build_version is like dev_build_prefixed_version, but without the "bigtable/" prefix
dev_build_version=$(shell echo $(dev_build_prefixed_version) | sed 's/^bigtable\///')

.PHONY: ci
ci: deps lint test

.PHONY: deps
deps:
	go mod download

.PHONY: updatedeps
updatedeps:
	go get -d -v -t -u -f ./...
	go mod tidy

.PHONY: lint
lint:
	@go install github.com/golangci/golangci-lint/v2/cmd/golangci-lint@v2.15.0
	golangci-lint run ./...

.PHONY: test
test: deps
	go test -race ./...

.PHONY: install
install:
	go install -ldflags '-X "main.version=dev build $(dev_build_version)"' ./...

.PHONY: release
release:
	@go install github.com/goreleaser/goreleaser@v1.21.0
	goreleaser release --clean

.PHONY: docker
docker:
	@echo $(dev_build_version) > VERSION
	docker build -t fullstorydev/cbtemulator:$(dev_build_version) .
	@rm VERSION
