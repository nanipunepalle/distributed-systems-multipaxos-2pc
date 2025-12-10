BINDIR := bin
CONFIGDIR := configs

PROTO_FILES := api/paxos.proto api/twopc.proto api/client.proto

# Configurable cluster topology (default: 3 clusters x 3 nodes)
CLUSTERS ?= 3
NODES ?= 3
ACCOUNTS ?= 9000
PORT ?= 5001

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
	go build -o $(BINDIR)/genconfig ./cmd/genconfig

# Generate configs for the specified topology
genconfig: build
	$(BINDIR)/genconfig -clusters=$(CLUSTERS) -nodes=$(NODES) -accounts=$(ACCOUNTS) -port=$(PORT) -out=$(CONFIGDIR)

# Run nodes based on generated configs (dynamic based on CLUSTERS * NODES)
run-dynamic: build genconfig
	mkdir -p logs
	@echo "Starting $(CLUSTERS) clusters x $(NODES) nodes = $$(( $(CLUSTERS) * $(NODES) )) total nodes..."
	@for i in $$(seq 1 $$(( $(CLUSTERS) * $(NODES) ))); do \
		$(BINDIR)/node -config $(CONFIGDIR)/node$$i.json >logs/node$$i.log 2>&1 & \
	done
	@echo "Started $$(( $(CLUSTERS) * $(NODES) )) nodes. Logs in ./logs"

# Auto-generate configs if they don't exist
$(CONFIGDIR)/node1.json: build
	@echo "Generating default configs (3 clusters x 3 nodes)..."
	$(BINDIR)/genconfig -clusters=3 -nodes=3 -out=$(CONFIGDIR)

run: build $(CONFIGDIR)/node1.json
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
	rm -f $(CONFIGDIR)/*.json 2>/dev/null || true

# Benchmark targets
bench: build
	$(BINDIR)/benchmark

bench-dynamic: build
	$(BINDIR)/benchmark -config=$(CONFIGDIR)/client.json -accounts=$(ACCOUNTS)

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

.PHONY: all proto build run run-dynamic genconfig stop clean bench bench-dynamic bench-read-heavy bench-write-heavy bench-cross-shard bench-intra-shard bench-skewed
