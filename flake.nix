{
  description = "Raft Study local DevOps and SRE lab";

  inputs.nixpkgs.url = "github:NixOS/nixpkgs/nixos-26.05";

  outputs = { nixpkgs, ... }: {
    devShells = nixpkgs.lib.genAttrs [ "x86_64-linux" "aarch64-linux" ] (system:
      let pkgs = nixpkgs.legacyPackages.${system};
      in {
        default = pkgs.mkShell {
          packages = with pkgs; [
            go gopls golangci-lint protobuf protoc-gen-go protoc-gen-go-grpc
            podman kind kubectl kubernetes-helm kustomize k9s
            opentofu just jq yq-go curl grpcurl
          ];
          shellHook = ''
            export KIND_EXPERIMENTAL_PROVIDER=podman
          '';
        };
      });
  };
}
