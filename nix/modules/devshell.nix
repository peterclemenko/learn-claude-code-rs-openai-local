{ inputs, ... }:
{
  perSystem =
    { config
    , self'
    , pkgs
    , lib
    , ...
    }:
    {
      devShells.default = pkgs.mkShell {
        name = "learn-claude-code-rs-openai-local-shell";
        SSL_CERT_FILE = "${pkgs.cacert}/etc/ssl/certs/ca-bundle.crt";
        NIX_SSL_CERT_FILE = "${pkgs.cacert}/etc/ssl/certs/ca-bundle.crt";
        SSL_CERT_DIR = "${pkgs.cacert}/etc/ssl/certs";
        inputsFrom = [
          # Note: Removed self'.devShells.rust if it enforces a Nix rust toolchain,
          # keeping pre-commit hooks intact.
          config.pre-commit.devShell # See ./nix/modules/pre-commit.nix
        ];
        packages = with pkgs; [
          rustup
          just
          nixd # Nix language server
          bacon
          mosquitto
          nats-server
          natscli
          pkg-config
          cacert
        ];

        shellHook = ''
          export SSL_CERT_FILE="${pkgs.cacert}/etc/ssl/certs/ca-bundle.crt"
          export SYSTEM_CERT_FILE="${pkgs.cacert}/etc/ssl/certs/ca-bundle.crt"
          export NIX_SSL_CERT_FILE="${pkgs.cacert}/etc/ssl/certs/ca-bundle.crt"
          export SSL_CERT_DIR="${pkgs.cacert}/etc/ssl/certs"
          export OTEL_SDK_DISABLED="''${OTEL_SDK_DISABLED:-true}"

          # Ensure user-level cargo bin (managed by rustup) is in PATH
          export PATH="$HOME/.cargo/bin:$PATH"

          # Initialize or verify rustup toolchain from rust-toolchain.toml
          rustup show active-toolchain > /dev/null 2>&1 || rustup show
        '';
      };
    };
}
