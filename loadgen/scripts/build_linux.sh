#!/usr/bin/env bash
# Build loadgen for the Linux VMs on Google Cloud.
# Run from the loadgen folder:   ./scripts/build_linux.sh
# Output: the file loadgen-linux-amd64 (copy it to the load generator VM).
#
# GOOS=linux, GOARCH=amd64: build for Linux on Intel/AMD CPUs (Google's e2/n2 machines are amd64).
# CGO_ENABLED=0: the file runs on its own, no C libraries needed on the VM.
set -euo pipefail
cd "$(dirname "$0")/.."
go vet ./...
go test ./...
CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -o loadgen-linux-amd64 .
echo "built: $(pwd)/loadgen-linux-amd64"
