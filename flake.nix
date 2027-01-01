{
  inputs = {
    nixpkgs.url = "github:nixos/nixpkgs/nixpkgs-unstable";
    flake-parts.url = "github:hercules-ci/flake-parts";
    flake-parts.inputs.nixpkgs-lib.follows = "nixpkgs";
    systems.url = "github:nix-systems/default";
    rust-flake.url = "github:juspay/rust-flake";
    rust-flake.inputs.nixpkgs.follows = "nixpkgs";

    git-hooks.url = "github:cachix/git-hooks.nix";
    git-hooks.flake = false;
  };

  outputs = inputs:
    inputs.flake-parts.lib.mkFlake { inherit inputs; } {
      systems = import inputs.systems;

      # Team tests use Rust for naive/A2A mocks and mosquitto/nats-server for broker-backed MQTT/NATS.
      # The NixOS observability module is exported separately below.
      imports = [
        ./nix/modules/devshell.nix
        ./nix/modules/pre-commit.nix
        ./nix/modules/rust.nix
      ];

      perSystem = { pkgs, ... }: {
        checks.otel-config-valid = pkgs.runCommand "check-otel-test-config"
          {
            nativeBuildInputs = [ pkgs.opentelemetry-collector-contrib pkgs.vector ];
          } ''
          export OTEL_RUN_DIR="$TMPDIR/otel-run"
          mkdir -p "$OTEL_RUN_DIR"
          otelcol-contrib validate --config ${./config/otel-test.yaml}
          vector validate --no-environment ${./ops/otel/vector.yaml}
          touch "$out"
        '';
      };

      flake.nixosModules.observability = import ./nix/modules/observability.nix;
    };
}
