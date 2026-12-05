# Run everything inside the Nix dev shell: `nix develop` (or direnv).

# All tests: local-s3 conformance, LTX replication contract, fleet end-to-end.
test:
    cargo test --workspace

# Build the example components.
example:
    cd examples/counter && cargo build --release --target wasm32-wasip2
    cd examples/queues-workflows && cargo build --release --target wasm32-wasip2

# Local development loop for the example (embedded S3, hot redeploy).
dev:
    cargo run -p rcell -- dev examples/counter

# Two processes + local S3 + kill -9 failover demo.
fleet:
    scripts/local-fleet.sh

# The standalone local S3 server.
s3:
    cargo run -p local-s3 -- --data .local-s3 --listen 127.0.0.1:9000 --bucket fleet

lint:
    cargo clippy --workspace --all-targets
