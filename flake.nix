{
  description = "rcell: self-hosted, distributed actors written in Rust (a celld-style runtime on wasmtime)";

  inputs = {
    nixpkgs.url = "github:NixOS/nixpkgs/nixpkgs-unstable";
    rust-overlay = {
      url = "github:oxalica/rust-overlay";
      inputs.nixpkgs.follows = "nixpkgs";
    };
    flake-utils.url = "github:numtide/flake-utils";
  };

  outputs = { self, nixpkgs, rust-overlay, flake-utils }:
    flake-utils.lib.eachDefaultSystem (system:
      let
        pkgs = import nixpkgs {
          inherit system;
          overlays = [ (import rust-overlay) ];
        };
        rust = pkgs.rust-bin.stable.latest.default.override {
          extensions = [ "rust-src" "rust-analyzer" "clippy" "rustfmt" ];
          # Host binaries plus the guest target that actors compile to.
          targets = [ "wasm32-wasip2" ];
        };
        # cargo-fuzz needs a nightly compiler (-Zsanitizer=address).
        nightly = pkgs.rust-bin.selectLatestNightlyWith (t: t.default.override {
          extensions = [ "rust-src" ];
        });
        # everystate: a TLA+ model checker (TLC-compatible) with trace
        # conformance (`everystate conform`). Checks specs/ and the JSONL
        # traces the simulator and the fleet tests write.
        everystate = pkgs.rustPlatform.buildRustPackage {
          pname = "everystate";
          version = "0.4.6";
          src = pkgs.fetchFromGitHub {
            owner = "mattzcarey";
            repo = "everystate";
            rev = "3217e0c9e1c12f4d2deca636c65895d94414af91";
            hash = "sha256-1157/kF8w4fNqDkxMmluCh+zTBd4Z8ZIcHhItsMB/L4=";
          };
          cargoLock.lockFile = ./nix/everystate-Cargo.lock;
          doCheck = false;
        };
      in
      {
        devShells.default = pkgs.mkShell {
          packages = [
            rust
            pkgs.wasm-tools # inspect actor components: `wasm-tools component wit x.wasm`
            pkgs.just
            pkgs.sqlite
            pkgs.awscli2 # poke at local-s3: `aws --endpoint-url http://127.0.0.1:9000 s3 ls`
            pkgs.curl
            pkgs.jq
            pkgs.pkg-config
            everystate
            pkgs.tlaplus18 # Java TLC, to cross-check everystate's verdicts
          ] ++ pkgs.lib.optionals pkgs.stdenv.hostPlatform.isDarwin [ pkgs.libiconv ];

          # Credentials for the bundled local-s3 server (it accepts any key,
          # but the AWS SDK chain still wants one to be present).
          AWS_ACCESS_KEY_ID = "rcell";
          AWS_SECRET_ACCESS_KEY = "rcell-local-secret";
          AWS_REGION = "us-east-1";
          RUST_LOG = "rcell=info";
        };

        # `nix develop .#fuzz -c cargo fuzz run <target>` (run inside fuzz/).
        devShells.fuzz = pkgs.mkShell {
          packages = [ nightly pkgs.cargo-fuzz pkgs.pkg-config ]
            ++ pkgs.lib.optionals pkgs.stdenv.hostPlatform.isDarwin [ pkgs.libiconv ];
        };

        packages.everystate = everystate;
      });
}
