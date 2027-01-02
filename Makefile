.PHONY: check check-all sim-pulicat-sm sim-pulicat sim-kafka compat-franz-go compat-librdkafka compat-kafka-cli compat-kafka-cli-tls compat-kafka-java compat-reference

FAST = -p pulicat-core -p pulicat-sim -p pulicat-contract -p pulicat-server-sim -p manifester-cluster-sim
# The kafka crates, without the simulation. Only the conformance suite pulls in the pulicat server,
# as a dev-dependency, to run a broker on in-memory stores.
KAFKA_TESTED = -p mds-kafka-broker-core -p mds-kafka-broker-storage \
	-p mds-kafka-broker-server -p mds-kafka-conformance
KAFKA = $(KAFKA_TESTED) -p mds-kafka-sim
# Seeds the kafka simulation runs in the fast check.
KAFKA_SIM_SEEDS = 500
# Seeds the whole-cluster simulation runs in the fast check.
CLUSTER_SIM_SEEDS = 16
# Where the compat-* targets find the broker.
BOOTSTRAP_SERVERS ?= localhost:19092
# Where compat-kafka-cli-tls finds the broker, and the certificate it trusts: by default those of
# KAFKA_REF_TLS_PORT=19093 tools/kafka-reference.sh start.
TLS_BOOTSTRAP_SERVERS ?= localhost:19093
TLS_CA ?= $(CURDIR)/target/kafka-reference-tls/mds-kafka-ref/cert.pem
# Copied crates whose memory-budget tests need one process per test, so they run under cargo-nextest.
VENDORED = -p mds-kafka-protocol -p mds-kafka-protocol-model

# Fast loop: core, sim and the store contract, and the kafka crates. The kafka tests include the
# advertised-versions test and the conformance suite against `manifester` with its allow-list (it
# starts its own broker and pulicat server on in-memory stores when KAFKA_BOOTSTRAP is not set).
# The vendored protocol crates run under nextest.
check:
	cargo fmt $(FAST) $(KAFKA) $(VENDORED) -- --check
	cargo clippy $(FAST) $(KAFKA) $(VENDORED) --all-targets -- -D warnings
	CLUSTER_SIM_SEEDS=$(CLUSTER_SIM_SEEDS) cargo test $(FAST) $(KAFKA_TESTED)
	SIM_SEEDS=$(KAFKA_SIM_SEEDS) cargo test -p mds-kafka-sim
	cargo nextest run $(VENDORED)
	cargo test --doc $(VENDORED)
	tools/check-deps.sh
	tools/check-module-cycles.sh
	tools/check-allow-lists.sh
	tools/loc.sh
	tools/not-built.sh

# Everything, including adapters, server, the manifester binary and its end-to-end tests. Tests that need DynamoDB Local run only when
# DYNAMO_ENDPOINT is set (for example DYNAMO_ENDPOINT=http://localhost:8000); otherwise they
# print that they were skipped and pass. The PostgreSQL tests run only when POSTGRES_URL is set
# (for example POSTGRES_URL=postgres://postgres:pulicat@localhost:5432/postgres), likewise. The
# S3 tests run only when S3_ENDPOINT is set (for example S3_ENDPOINT=http://localhost:8333, SeaweedFS
# with a bucket named pulicat), likewise. tools/test-stores.sh start runs all three at these addresses.
# Separate build folder so this target does not force the fast check to rebuild.
check-all:
	CARGO_TARGET_DIR=target/all cargo fmt --all -- --check
	CARGO_TARGET_DIR=target/all cargo clippy --workspace --all-targets -- -D warnings
	CARGO_TARGET_DIR=target/all cargo test --workspace --exclude mds-kafka-protocol --exclude mds-kafka-protocol-model
	CARGO_TARGET_DIR=target/all cargo nextest run $(VENDORED)
	CARGO_TARGET_DIR=target/all cargo test --doc $(VENDORED)
	tools/check-deps.sh
	tools/check-module-cycles.sh
	tools/loc.sh
	tools/not-built.sh

sim-pulicat-sm:
	SIM_SEEDS=10000 cargo test --release -p pulicat-sim -- --nocapture

# The whole-server simulation over many seeds, in release; prints the coverage table.
sim-pulicat:
	SIM_SEEDS=1000 cargo test --release -p pulicat-server-sim -- --nocapture

# The whole-cluster simulation over many seeds, in release; prints the coverage table. A failure
# names the seed and how to run it again on its own.
sim-kafka:
	CLUSTER_SIM_SEEDS=1000 cargo test --release -p manifester-cluster-sim --test it -- --nocapture

# The external client suites against the broker at BOOTSTRAP_SERVERS, in allow mode: only the tests in
# the suite's tests.allow run, and any failure fails. Start a broker first; for the reference broker,
# tools/kafka-reference.sh start (librdkafka wants KAFKA_NUM_PARTITIONS=4 for the reference).
compat-franz-go:
	BOOTSTRAP_SERVERS=$(BOOTSTRAP_SERVERS) MODE=allow tools/compat/franz-go/run.sh

compat-librdkafka:
	BOOTSTRAP_SERVERS=$(BOOTSTRAP_SERVERS) MODE=allow tools/compat/librdkafka/run.sh

compat-kafka-cli:
	BOOTSTRAP_SERVERS=$(BOOTSTRAP_SERVERS) MODE=allow tools/compat/kafka-cli/run.sh

# The same scenarios over TLS, those in tests.tls.allow.
compat-kafka-cli-tls:
	BOOTSTRAP_SERVERS=$(TLS_BOOTSTRAP_SERVERS) TLS=1 TLS_CA=$(TLS_CA) MODE=allow tools/compat/kafka-cli/run.sh

compat-kafka-java:
	BOOTSTRAP_SERVERS=$(BOOTSTRAP_SERVERS) MODE=allow tools/compat/kafka-java/run.sh

# The ceiling against Kafka 3.9.1, each suite on its own freshly started reference broker (Podman): only
# the tests named in each reference.pass run, and any of them that does not pass fails. FULL=1 runs every
# candidate instead and fails if a suite's passing names differ from its reference.pass. The suites run
# side by side, kafka-java after the rest unless ALL_AT_ONCE=1.
compat-reference:
	tools/compat-reference.sh
