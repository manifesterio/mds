.PHONY: check

check:
	cargo fmt --all -- --check
	cargo clippy --workspace --all-targets -- -D warnings
	cargo test --workspace
	ops/check-deps.sh
	ops/check-module-cycles.sh
	ops/loc.sh

.PHONY: sim

sim:
	SIM_SEEDS=10000 cargo test --release -p pulicat-sim -- --nocapture
