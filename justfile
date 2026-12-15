# Run everything inside the Nix dev shell: `nix develop` (or direnv).

# All tests: unit, deterministic simulation, local-s3 conformance, fleet
# end-to-end, protocol end-to-end (including spec trace conformance).
test:
    cargo test --workspace

# Every verification layer, in order (see docs/verification.md).
verify: specs test dst conform fuzz-smoke

# TLA+: model-check every configuration against its pinned verdict.
specs:
    specs/check.sh

# Deterministic simulation soak: SEEDS seeds per configuration.
dst SEEDS="20000":
    CYTRA_DST_SEEDS={{SEEDS}} cargo test --release -p cytra-sim

# Simulator traces checked against the specs with everystate conform.
conform SEEDS="50":
    scripts/conform-sim.sh {{SEEDS}}

# One fuzz target for SECS seconds (nightly; runs in the fuzz shell).
fuzz TARGET SECS="300":
    cd fuzz && nix develop ..#fuzz -c cargo fuzz run -O {{TARGET}} -- -max_total_time={{SECS}}

# Every fuzz target for a minute.
fuzz-smoke:
    for t in follower_cell ltx_decode local_s3_model protocol_sim; do just fuzz $t 60; done

# Build the example components.
example:
    cd examples/counter && cargo build --release --target wasm32-wasip2
    cd examples/queues-workflows && cargo build --release --target wasm32-wasip2
    cd examples/chat-app && cargo build --release --target wasm32-wasip2
    cd examples/canvas && cargo build --release --target wasm32-wasip2
    cd examples/saas && cargo build --release --target wasm32-wasip2
    cd examples/render && cargo build --release --target wasm32-wasip2
    cd examples/tickets && cargo build --release --target wasm32-wasip2

# The chat app (examples/chat-app) on the dev loop.
chat:
    cargo run -p cytra --release -- dev examples/chat-app

# Correctness and latency run against a running chat app.
chat-check BASE="http://127.0.0.1:9876" *ARGS="--rooms 4 --clients 8 --messages 30 --chaos 0.15":
    node examples/chat-app/tools/check.mjs --base {{BASE}} {{ARGS}}

# Local development loop for the example (embedded S3, hot redeploy).
dev:
    cargo run -p cytra -- dev examples/counter

# Two processes + local S3 + kill -9 failover demo.
fleet:
    scripts/local-fleet.sh

# The standalone local S3 server.
s3:
    cargo run -p local-s3 -- --data .local-s3 --listen 127.0.0.1:9000 --bucket fleet

lint:
    cargo clippy --workspace --all-targets -- -D warnings

# The canvas fleet demo (examples/canvas): dashboard on :9300.
canvas-demo:
    cargo build -p cytra --release
    cd examples/canvas && cargo build --release --target wasm32-wasip2
    node examples/canvas/tools/demo.mjs

# The SaaS billing demo (examples/saas): dashboard on :9400.
saas-demo:
    cargo build -p cytra --release
    cd examples/saas && cargo build --release --target wasm32-wasip2
    node examples/saas/tools/demo.mjs

# The render farm demo (examples/render): dashboard on :9600.
render-demo:
    cargo build -p cytra --release
    cd examples/render && cargo build --release --target wasm32-wasip2
    node examples/render/tools/demo.mjs

# The ticket drop demo (examples/tickets): dashboard on :9500.
tickets-demo:
    cargo build -p cytra --release
    cd examples/tickets && cargo build --release --target wasm32-wasip2
    node examples/tickets/tools/demo.mjs
