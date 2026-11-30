.PHONY: check check-all sim

# Fast loop: core and sim only.
check:
	cargo fmt -p pulicat-core -p pulicat-sim -- --check
	cargo clippy -p pulicat-core -p pulicat-sim --all-targets -- -D warnings
	cargo test -p pulicat-core -p pulicat-sim
	ops/check-deps.sh
	ops/check-module-cycles.sh
	ops/loc.sh

# Everything, including adapters and server. Tests that need DynamoDB Local run only when
# DYNAMO_ENDPOINT is set (for example DYNAMO_ENDPOINT=http://localhost:8000); otherwise they
# print that they were skipped and pass.
check-all:
	cargo fmt --all -- --check
	cargo clippy --workspace --all-targets -- -D warnings
	cargo test --workspace
	ops/check-deps.sh
	ops/check-module-cycles.sh
	ops/loc.sh

sim:
	SIM_SEEDS=10000 cargo test --release -p pulicat-sim -- --nocapture
