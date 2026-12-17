{
  description = "Leonard — offline-first state library";

  inputs = {
    nixpkgs.url = "github:nixos/nixpkgs/nixpkgs-unstable";
    flake-parts.url = "github:hercules-ci/flake-parts";
    flake-parts.inputs.nixpkgs-lib.follows = "nixpkgs";
    systems.url = "github:nix-systems/default";
    rust-flake.url = "github:juspay/rust-flake";
    rust-flake.inputs.nixpkgs.follows = "nixpkgs";
  };

  outputs = inputs:
    inputs.flake-parts.lib.mkFlake { inherit inputs; } {
      systems = import inputs.systems;

      imports = [
        inputs.rust-flake.flakeModules.default
        inputs.rust-flake.flakeModules.nixpkgs
      ];

      perSystem = { config, self', pkgs, ... }:
        let
          craneLib = config.rust-project.crane-lib;
          src = config.rust-project.src;
          workspaceArgs = {
            inherit src;
            pname = "leonard-workspace";
            version = "0.1.0";
            strictDeps = true;
            nativeBuildInputs = with pkgs; [
              pkg-config
              makeWrapper
            ];
          };
        in
        {
          rust-project.toolchain = (pkgs.rust-bin.fromRustupToolchainFile ./rust-toolchain.toml).override {
            extensions = [ "rust-src" "rust-analyzer" "clippy" "rustfmt" ];
          };

          # Use json2x from the binary cache instead of building crane-utils
          # with nixpkgs' rustc, which would pull a second ~1.7 GB Rust/LLVM
          # toolchain into the store just to rewrite Cargo.toml files.
          rust-project.crane-lib =
            ((inputs.rust-flake.inputs.crane.mkLib pkgs).overrideToolchain config.rust-project.toolchain).overrideScope
              (_final: prev: {
                writeTOML = name: contents: (pkgs.formats.toml { }).generate name contents;
              });

          packages.default = self'.packages.leonard;

          # Exposed so CI can keep the vendored crate sources in the Nix cache
          # without having to cache the whole Rust toolchain.
          packages.ci-vendor-deps = craneLib.vendorCargoDeps workspaceArgs;

          devShells.default = pkgs.mkShell {
            name = "leonard";
            inputsFrom = [ self'.devShells.rust ];
            packages = with pkgs; [
              jujutsu
              mold
              nixd
              sqlite
            ];
          };

          checks = {
            workspace-test = craneLib.cargoTest (workspaceArgs // {
              cargoArtifacts = craneLib.buildDepsOnly workspaceArgs;
              cargoTestExtraArgs = "--workspace";
            });
            formatting = craneLib.cargoFmt {
              inherit src;
              pname = "leonard-workspace";
              version = "0.1.0";
            };
          };
        };
    };
}
