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
          ] ++ pkgs.lib.optionals pkgs.stdenv.hostPlatform.isDarwin [ pkgs.libiconv ];

          # Credentials for the bundled local-s3 server (it accepts any key,
          # but the AWS SDK chain still wants one to be present).
          AWS_ACCESS_KEY_ID = "rcell";
          AWS_SECRET_ACCESS_KEY = "rcell-local-secret";
          AWS_REGION = "us-east-1";
          RUST_LOG = "rcell=info";
        };
      });
}
