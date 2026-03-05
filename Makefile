.PHONY: build test bench crashtest dashboard lint clean

build:
	go build ./...

test:
	go test ./... -race -count=1 -v

bench:
	go run ./cmd/bench --duration=30s --db=/tmp/bench-$(shell date +%s)

crashtest:
	go run ./cmd/crashtest --keys=10000 --db=/tmp/crash-$(shell date +%s)

dashboard:
	go run ./cmd/kvstore --dashboard

lint:
	go vet ./...

clean:
	rm -rf /tmp/kvstore-* /tmp/bench-* /tmp/crash-*
