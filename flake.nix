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

      perSystem = { config, self', pkgs, ... }: {
        rust-project.toolchain = (pkgs.rust-bin.fromRustupToolchainFile ./rust-toolchain.toml).override {
          extensions = [ "rust-src" "rust-analyzer" "clippy" "rustfmt" ];
        };

        packages.default = self'.packages.leonard;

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

        checks =
          let
            craneLib = config.rust-project.crane-lib;
            src = config.rust-project.src;
            args = {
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
            workspace-test = craneLib.cargoTest (args // {
              cargoArtifacts = craneLib.buildDepsOnly args;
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
