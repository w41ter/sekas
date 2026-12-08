# set makefile echo back
ifdef VERBOSE
	V :=
else
	V := @
endif

GRCOV := $(shell command -v grcov 2> /dev/null)
PERF_LAB_CONF ?= conf/perf-lab-snapshot.toml
PERF_LAB_BASELINE ?=
PERF_LAB_CATEGORY ?= sentinel
PERF_LAB_OUT_DIR ?= target/perf-lab

.PHONY: build
## build : Build binary
build:
	$(V)cargo build

.PHONY: etcd
## etcd : Run etcd server
etcd:
	cargo run --all-features -- start --db /tmp/store --addr '127.0.0.1:2379' --init

.PHONY: lint
## lint : Lint codespace
lint:
	$(V)cargo clippy --workspace --exclude raft-engine \
		--exclude raft \
		--exclude raft-proto \
		--tests --all-features -- -D warnings

.PHONY: fmt
## fmt : Format all code
fmt:
	$(V)cargo fmt --all -- --check

.PHONY: test
## test : Run test
test:
	$(V)cargo test --workspace -- $(FILTER)

.PHONY: perf-lab
## perf-lab : Run a semantic category; optionally compare PERF_LAB_BASELINE
perf-lab:
	$(V)cargo run --release --bin sekas -- perf-lab \
		--conf $(PERF_LAB_CONF) \
		--category $(PERF_LAB_CATEGORY) \
		$(if $(PERF_LAB_BASELINE),--baseline $(PERF_LAB_BASELINE)) \
		--out-dir $(PERF_LAB_OUT_DIR) \
		--fail-on-regression

.PHONY: clean
## clean : Clean build env
clean:
	$(V)cargo clean

.PHONY: coverage
## coverage : Run test with coverage
coverage:
ifndef GRCOV
	$(error "grcov is not avaiable, please install it by: cargo install grcov")
endif

	# $(V)CARGO_INCREMENTAL=0
	$(V)RUSTFLAGS="-Zprofile" \
		cargo test --workspace -- $(FILTER)
	$(V)grcov . -s . --binary-path ./target/debug/ \
		-t lcov \
		--branch \
		--ignore-not-existing \
		--ignore "/*" \
		-o ./target/debug/coverage/lcov.info
	$(V)genhtml -o ./target/debug/coverage/ \
		--show-details \
		--highlight \
		--ignore-errors source \
		--legend ./target/debug/coverage/lcov.info
	$(V)echo "the coverage report is generated in: ./target/debug/coverage"

.PHONY: generate-dashboard
## generate-dashboard : Generate the Sekas Grafana dashboard
generate-dashboard:
	$(V)mkdir -p target
	$(V)python3 scripts/server.dashboard.py > target/sekas-dashboard.json
	$(V)echo "Grafana dashboard generated at target/sekas-dashboard.json"

.PHONY: help
## help : Print help message
help: Makefile
	@sed -n 's/^##//p' $< | awk 'BEGIN {FS = ":"} {printf "\033[36m%-13s\033[0m %s\n", $$1, $$2}'
