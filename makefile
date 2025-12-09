BINDIR := bin
CONFIGDIR := configs

PROTO_FILES := api/paxos.proto api/twopc.proto api/client.proto

all: proto build

proto:
	protoc \
	  --go_out=. --go_opt=paths=source_relative \
	  --go-grpc_out=. --go-grpc_opt=paths=source_relative \
	  $(PROTO_FILES)

build:
	go build -o $(BINDIR)/node      ./cmd/node
	go build -o $(BINDIR)/client    ./cmd/client
	go build -o $(BINDIR)/runner    ./cmd/runner
	go build -o $(BINDIR)/benchmark ./cmd/benchmark
	go build -o $(BINDIR)/reshard   ./cmd/reshard
	go build -o $(BINDIR)/inspect   ./cmd/inspect

run: build
	mkdir -p logs
	# kill any old nodes on those ports (optional; platform specific)
	# pkill -f "bin/node" || true

	$(BINDIR)/node -config $(CONFIGDIR)/node1.json >logs/node1.log 2>&1 &
	$(BINDIR)/node -config $(CONFIGDIR)/node2.json >logs/node2.log 2>&1 &
	$(BINDIR)/node -config $(CONFIGDIR)/node3.json >logs/node3.log 2>&1 &
	$(BINDIR)/node -config $(CONFIGDIR)/node4.json >logs/node4.log 2>&1 &
	$(BINDIR)/node -config $(CONFIGDIR)/node5.json >logs/node5.log 2>&1 &
	$(BINDIR)/node -config $(CONFIGDIR)/node6.json >logs/node6.log 2>&1 &
	$(BINDIR)/node -config $(CONFIGDIR)/node7.json >logs/node7.log 2>&1 &
	$(BINDIR)/node -config $(CONFIGDIR)/node8.json >logs/node8.log 2>&1 &
	$(BINDIR)/node -config $(CONFIGDIR)/node9.json >logs/node9.log 2>&1 &
	@echo "Started 9 nodes. Logs in ./logs"

stop:
	pkill -f "bin/node" || true

clean:
	rm -rf $(BINDIR) logs data

# Benchmark targets
bench: build
	$(BINDIR)/benchmark

bench-read-heavy: build
	$(BINDIR)/benchmark -read-pct=80 -cross-pct=50 -skew=0

bench-write-heavy: build
	$(BINDIR)/benchmark -read-pct=20 -cross-pct=50 -skew=0

bench-cross-shard: build
	$(BINDIR)/benchmark -read-pct=0 -cross-pct=100 -skew=0

bench-intra-shard: build
	$(BINDIR)/benchmark -read-pct=0 -cross-pct=0 -skew=0

bench-skewed: build
	$(BINDIR)/benchmark -read-pct=50 -cross-pct=50 -skew=0.9

.PHONY: all proto build run stop clean bench bench-read-heavy bench-write-heavy bench-cross-shard bench-intra-shard bench-skewed
