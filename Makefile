.PHONY: check check-all sim sim-server

FAST = -p pulicat-core -p pulicat-sim -p pulicat-contract -p pulicat-server-sim
# The kafka crates that do not pull in the pulicat server or its backends.
KAFKA = -p mds-kafka-proto -p mds-kafka-protocol -p mds-kafka-controller-core \
	-p mds-kafka-controller-server -p mds-kafka-broker-core -p mds-kafka-broker-storage \
	-p mds-kafka-broker-server -p mds-kafka-sim

# Fast loop: core, sim and the store contract, and the kafka crates.
check:
	cargo fmt $(FAST) $(KAFKA) -- --check
	cargo clippy $(FAST) $(KAFKA) --all-targets -- -D warnings
	cargo test $(FAST) $(KAFKA)
	tools/check-deps.sh
	tools/check-module-cycles.sh
	tools/loc.sh
	tools/not-built.sh

# Everything, including adapters, server, the manifester binary and its end-to-end tests. Tests that need DynamoDB Local run only when
# DYNAMO_ENDPOINT is set (for example DYNAMO_ENDPOINT=http://localhost:8000); otherwise they
# print that they were skipped and pass. The PostgreSQL tests run only when POSTGRES_URL is set
# (for example POSTGRES_URL=postgres://postgres:pulicat@localhost:5432/postgres), likewise. The
# S3 tests run only when S3_ENDPOINT is set (for example S3_ENDPOINT=http://localhost:8333, SeaweedFS
# with a bucket named pulicat), likewise.
# Separate build folder so this target does not force the fast check to rebuild.
check-all:
	CARGO_TARGET_DIR=target/all cargo fmt --all -- --check
	CARGO_TARGET_DIR=target/all cargo clippy --workspace --all-targets -- -D warnings
	CARGO_TARGET_DIR=target/all cargo test --workspace
	tools/check-deps.sh
	tools/check-module-cycles.sh
	tools/loc.sh
	tools/not-built.sh

sim:
	SIM_SEEDS=10000 cargo test --release -p pulicat-sim -- --nocapture

# The whole-server simulation over many seeds, in release; prints the coverage table.
sim-server:
	SIM_SEEDS=1000 cargo test --release -p pulicat-server-sim -- --nocapture
