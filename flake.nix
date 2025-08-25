{
  description = "TG Spam Bot Go Project with Docker Build using Nix (NixOS Go expressions)";

  inputs = {
    nixpkgs.url = "github:NixOS/nixpkgs/nixos-24.11";
    flake-utils.url = "github:numtide/flake-utils";
  };

  outputs =
    {
      self,
      nixpkgs,
      flake-utils,
    }:
    flake-utils.lib.eachDefaultSystem (
      system:
      let
        pkgs = import nixpkgs { inherit system; };

        goApp = pkgs.buildGoModule {
          pname = "spam-bot";
          version = "1.0.0";
          src = ./.;

          vendorHash = null;
        };

        dockerImage = pkgs.dockerTools.buildImage {
          name = "spam-bot";
          tag = "latest";

          copyToRoot = pkgs.buildEnv {
            name = "go-app-root";
            paths = [ goApp ];
            pathsToLink = [ "/bin" ];
          };

          runAsRoot = ''
            mkdir -p /tmp /data
            chmod 1777 /tmp /data
          '';

          config = {
            Env = [ "SSL_CERT_FILE=${pkgs.cacert}/etc/ssl/certs/ca-bundle.crt" ];
            Cmd = [ "/bin/spam-bot" ];
            WorkingDir = "/data";
          };
        };

      in
      {
        packages = {
          default = dockerImage;
          binary = goApp;
        };
        devShell = pkgs.mkShell { buildInputs = [ pkgs.go ]; };
      }
    );
}
