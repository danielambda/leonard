{
  description = "A basic flake with a shell";
  inputs = {
    nixpkgs.url = "github:NixOS/nixpkgs/nixpkgs-unstable";
    systems.url = "github:nix-systems/default";
    flake-utils = {
      url = "github:numtide/flake-utils";
      inputs.systems.follows = "systems";
    };
  };

  outputs = { nixpkgs, flake-utils, ... }:
    flake-utils.lib.eachDefaultSystem (system:
      let
        pkgs = nixpkgs.legacyPackages.${system};
      in {
        devShell = pkgs.mkShell {
          packages = with pkgs; [
            jujutsu

            nixd

            rustc
            cargo
            rustfmt
            mold
            clippy
            rust-analyzer

            # SQLite CLI for inspecting local prototype databases. The Rust
            # build links its own SQLite through rusqlite's `bundled` feature,
            # so no system libsqlite is required.
            sqlite
          ];
        };
      }
    );
}

