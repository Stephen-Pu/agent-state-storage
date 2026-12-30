# Build & Test Guide

This document covers the local developer workflow and the CI pipeline. All
commands assume you are at the project root (the directory containing this
file).

## TL;DR

```bash
make all          # Build C/C++, run ctest, build Go, run Go unit tests, run Python E2E.
```

Or run any stage on its own — see `make help`.

## Prerequisites

| Stage              | Required                                              |
| ------------------ | ----------------------------------------------------- |
| C/C++              | `cmake ≥ 3.22`, `ninja-build`, `g++` (or `clang++`)    |
| Go components      | `go 1.22+`                                            |
| Python E2E adapter | `python 3.10+`, `pip install cffi pytest`             |
| Helm lint (CI)     | `helm ≥ 3.14`                                          |

### Ubuntu 22.04 one-liner

```bash
sudo apt-get install -y cmake ninja-build g++ pkg-config python3-pip golang-1.22
pip install cffi pytest
```

### macOS

```bash
brew install cmake ninja python go
pip3 install cffi pytest
```

No external dependency is required for the default build:
* **GTest** is fetched at configure time via CMake `FetchContent` if not on
  the system (~30s extra on first configure).
* **RocksDB / etcd / NIXL / SPDK** are gated behind CMake options
  (`KVCACHE_ENABLE_ROCKSDB`, `KVCACHE_ENABLE_ETCD`, ...) and default to OFF.
  The default build links against the in-tree facades, which return
  "compiled-out" errors for these backends — sufficient for unit tests and
  the in-process demo.

## C/C++ build

```bash
make build           # configure + compile (Debug, Ninja by default)
make test            # run ctest after build
```

Equivalent CMake commands:

```bash
cmake -S src -B build -G Ninja -DCMAKE_BUILD_TYPE=Debug
cmake --build build -j
ctest --test-dir build --output-on-failure
```

### Build options

```bash
cmake -S src -B build \
  -DKVCACHE_ENABLE_ROCKSDB=ON  \  # link real librocksdb (apt: librocksdb-dev)
  -DKVCACHE_ENABLE_ETCD=ON     \  # compile GrpcEtcdClient (needs vendored proto)
  -DKVCACHE_HAVE_GRPC=ON       \  # real gRPC NodeData service + client (needs grpc + protoc)
  -DKVCACHE_ENABLE_SPDK=ON     \  # SPDK user-space NVMe backend (A3; needs SPDK stack)
  -DKVCACHE_ENABLE_CUDA=ON     \  # CUDA pinned-tier path (A2; full GDS/GPUDirect-Storage still TODO)
  -DKVCACHE_BUILD_TESTS=OFF       # skip the gtest binaries (~80)
```

> **Regulated Mode (A10)** is a runtime opt-in on the `kvstore-node` binary, not a
> build flag: pass `--regulated-mode` with one or more `--boundary-allow <host-glob|CIDR>`
> rules. Off by default ⇒ unchanged behavior. See `docs/dev-notes/specs/2026-07-01-a10-regulated-mode-design.md`.

### Outputs

| Target                      | Path                                  |
| --------------------------- | ------------------------------------- |
| `libkvcache.so` (Core ABI)  | `build/core-abi/libkvcache.{so,dylib}` |
| `kvstore-node` binary       | `build/kvstore-node/kvstore-node`     |
| `kvagent` binary            | `build/kvagent/kvagent`               |
| Test binaries (~80)         | `build/tests/unit/test_*`             |

### Running a single test

```bash
ctest --test-dir build -R '^test_art_index$' --output-on-failure
# or
./build/tests/unit/test_art_index --gtest_filter='ArtIndexTest.*'
```

## Go components

```bash
make go             # build control-plane + operator + kvctl
make go-test        # vet + short unit tests (no integration)
make go-it          # integration: tests of the control plane and the operator with a real etcd
```

The embedded-etcd integration tests are guarded by the `integration` build
tag, so they only run when explicitly invoked. They reserve two free TCP
ports per test invocation — no external etcd is needed.

## Python E2E adapter

```bash
make py-test        # builds libkvcache.so first, then pytest
```

The test (`src/adapters/vllm/tests/test_e2e_demo.py`) exercises the full
two-request prefix-reuse flow against the in-process backend:

```
Request A: 32 tokens → reserve → write → publish → seal
Request B: 32 + 3 tokens → lookup → expect 32 matched tokens → fetch → verify bytes
```

To run against a pre-built library:

```bash
KVCACHE_LIB=/abs/path/to/libkvcache.so pytest src/adapters/vllm/tests -v
```

## Python SDK and agent framework integrations (M1)

The session API (`agentstate.v1`) is served by `kvstore-node` when it is built
with gRPC C++ (`brew install grpc` on macOS; on Linux, Ubuntu 24.04's
`libgrpc++-dev protobuf-compiler-grpc` — 22.04's gRPC package has no CMake
config, so the node builds without it there).

```bash
cmake -S src -B build -G Ninja -DCMAKE_BUILD_TYPE=Release
cmake --build build --target kvstore-node
build/kvstore-node/kvstore-node --listen-address 127.0.0.1 --grpc-port 7000 --state-dir ./agent-state

python3 -m venv .venv && source .venv/bin/activate
pip install -e "src/sdk/python[openai-agents,langgraph,test]"
KVSTORE_NODE_BIN=build/kvstore-node/kvstore-node pytest src/sdk/python/tests
python examples/m1_quickstart.py --target localhost:7000
```

Without `--state-dir` the node keeps agent state in memory only. The Python
stubs are committed; regenerate them with `scripts/gen_python_proto.sh` after
changing `src/core/proto/agentstate.proto`.

On macOS with Homebrew, if both `openssl@3` and `openssl@4` are installed,
configure with `-DOPENSSL_ROOT_DIR=$(brew --prefix openssl@3)` so the build
uses the same OpenSSL as Homebrew's gRPC.

## CI

GitHub Actions (`.github/workflows/ci.yml`) runs these jobs on every push and PR:

| Job                  | Time   | What it does                                  |
| -------------------- | ------ | --------------------------------------------- |
| `cpp`                | ~3 min | CMake + Ninja + ctest (26 binaries)            |
| `go-cp`              | ~1 min | `go vet`, `go build`, `go test -short`         |
| `go-cp-integration`  | ~2 min | control-plane tests with an embedded etcd       |
| `go-operator`        | ~1 min | `go vet`, `go build`, `go test`, also with a real etcd |
| `go-kvctl`           | ~30 s  | `go vet`, `go build`                           |
| `python-adapter`     | ~3 min | Build `libkvcache.so` + pytest E2E             |
| `python-sdk`         | ~5 min | Ubuntu 24.04: `kvstore-node` with gRPC, agent-state ctest, SDK + integrations pytest, node and control plane with an etcd that has access control |
| `helm-lint`          | ~30 s  | `helm lint` + chart tests + `helm template`    |

Total wall-clock ≈ 5 minutes (jobs run in parallel).

## Troubleshooting

### "GTest not found"

Expected on fresh systems. The configure step will automatically fall back to
`FetchContent` (downloads GoogleTest v1.14.0 from the release archive). The
first configure adds ~30 s; subsequent configures cache the source.

If FetchContent fails (e.g. no network), install the system package:
```bash
sudo apt-get install libgtest-dev libgmock-dev
```

### "RocksDB not compiled in (define KVCACHE_HAVE_ROCKSDB)"

Expected when running the seal-path test without RocksDB installed. The
test takes the facade branch and asserts the error contract. To run the
full integration:

```bash
sudo apt-get install librocksdb-dev
cmake -S src -B build -DKVCACHE_ENABLE_ROCKSDB=ON
cmake --build build -j
ctest --test-dir build -R rocksdb_store
```

### "libkvcache.so not found" (Python)

The adapter walks up to `build/core-abi/`. If you used a non-default build
directory, set `KVCACHE_LIB` explicitly:

```bash
export KVCACHE_LIB=$PWD/release-build/core-abi/libkvcache.so
```

### Embedded etcd "not ready in 20s"

The default 20-second deadline is generous for CI. On a heavily loaded
machine, increase the timeout by editing the test or run only one at a time:

```bash
go test -tags=integration -run TestRegistry_RegisterAndExpire -timeout 5m ./internal/membership
```

### gRPC / Protobuf build attempts

Build will skip `core/proto/` if `protoc` isn't installed. Install it only
when you need the generated stubs:

```bash
sudo apt-get install protobuf-compiler
```

## Repository layout

```
KV_Cache/
├── BUILD.md                # this file
├── Makefile                # top-level entry point
├── .github/workflows/ci.yml
├── scripts/
│   ├── build.sh
│   └── test.sh
├── KV_Cache_HLD_*.md        # design documents (not generated)
├── KV_Cache_LLD_*.md
└── src/                     # all source (English-only)
    ├── CMakeLists.txt
    ├── include/kvcache/     # public C ABI headers
    ├── core/                # shared C++ libs + protobuf schemas
    ├── core-abi/            # libkvcache.so
    ├── kvstore-node/        # data-plane C++ node binary
    ├── kvagent/             # sidecar C++ binary
    ├── control-plane/       # Go CP
    ├── operator/            # Go K8s operator
    ├── kvctl/               # Go CLI
    ├── adapters/            # vLLM / SGLang / AIBrix / TRT-LLM
    ├── deploy/              # Helm + CRDs
    └── tests/               # unit (gtest) + e2e (pytest)
```
