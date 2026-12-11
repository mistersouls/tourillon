# Tourillon

**A distributed key-value store with no leader to elect and no central
controller to operate.**

Tourillon is an early-stage, leaderless database built for teams who want to
explore distributed storage without first adopting a large control plane. Run
database nodes as native applications, let them discover peers, and use the
same small command-line client to write, read, and delete values.

> **Development preview:** Tourillon is evolving quickly and has no public
> stability guarantee. Do not use it for critical or irreplaceable data.

[![Single-node Docker Compose example: start Tourillon, write a value, and read it back.](docs/assets/tourillon.gif)](examples/docker/README.md)

**Want to see it in action?** Try the
[Docker Compose example](examples/docker/README.md): start one node and use
the client to write, read, and delete a value. Docker handles the setup,
including certificates and configuration. This is a local example, not a
production deployment.

## What you can do

- **Operate nodes:** configure and start nodes, check connectivity, inspect
  their state, and request that a node join a cluster.
- **Manage data:** write, read, and delete values by key. Use namespaces to
  organize keys and choose how many responses a request requires.
- **Run across machines:** distribute and replicate data across nodes, with
  background reconciliation when replicas need to catch up.
- **Secure connections:** use certificates to authenticate and encrypt
  connections between clients and nodes and between nodes.

## Choose how to try Tourillon

| Path | Choose it when you want to... |
| --- | --- |
| [Try with Docker](examples/docker/README.md) | Start a local node and client with certificates and configuration generated for you. |
| [Install natively](#install-natively) | Run the applications directly on Windows, Linux, or macOS, with no additional runtime to install. |

## Install natively

Install `tourillon` on machines that will run nodes, and `tourctl` on machines
used to administer nodes or manage data. The
[installation guide](docs/installation.md) covers downloads, platform
requirements, installation, and troubleshooting.

## Your first node and first value

With both applications installed, this walkthrough starts one local node,
creates a client identity, and writes and reads a value. The commands below
use a Unix shell. This is a local trial, not a production cluster.

Create a working directory and generate a local certificate authority:

```sh
mkdir -p tourillon-demo
cd tourillon-demo
tourillon config ca ./certs
```

Generate the node configuration. `1Gi` is the storage allocation for a group;
adjust it to suit your machine:

```sh
tourillon config node node-1 ./data 1Gi \
  ./certs/ca-cert.pem ./certs/ca-key.pem \
  --output-file ./node.toml
```

Generate a client configuration for the node's local client and peer
endpoints, then start the node:

```sh
tourillon config client local-user \
  --ca-cert ./certs/ca-cert.pem \
  --ca-key ./certs/ca-key.pem \
  --output-file ./tourconf.toml \
  --client-address 127.0.0.1:7000 \
  --peer-address 127.0.0.1:7001

tourillon node start ./node.toml
```

Leave the node running. In a **second terminal** opened in the same
`tourillon-demo` directory, write and read a value:

```sh
tourctl put greeting "Hello, Tourillon!" --tourconf ./tourconf.toml
tourctl get greeting --tourconf ./tourconf.toml
```

Delete the value when you are finished:

```sh
tourctl delete greeting --tourconf ./tourconf.toml
```

The default namespace is `default`; use `--namespace` to select another
namespace for any of these commands.
This walkthrough is local-only. It is not a remote or multi-node deployment
guide; review the [current limitations](docs/status.md) before moving beyond
local evaluation.

**Protect the generated files.** The CA private key can issue trusted
certificates. Node and client configuration files contain private key material
as well. Do not publish them or share them as ordinary logs or support files.

## Check a node

With the node from the walkthrough running, check its client connection and
report its state:

```sh
tourctl probe ping client --tourconf ./tourconf.toml
tourctl node status 127.0.0.1:7001 --tourconf ./tourconf.toml
tourctl node list 127.0.0.1:7001 --tourconf ./tourconf.toml
```

Both commands under `node` require the observer's peer address. `node list`
shows the members known to that observer.
Run `tourctl node --help` to
see node commands and `tourctl --help` for data commands.

## Before using Tourillon

This preview is for evaluation, not production. Namespaces organize keys but
**do not isolate tenants**: they have no access controls or quotas. A trusted
client certificate does not restrict access to a particular namespace.
Replica placement does not yet account for separate failure domains.
See [current capabilities and limitations](docs/status.md) before deploying
more than the local example.

## Learn more

- [Installation guide](docs/installation.md) — platform options and
  troubleshooting.
- [Current capabilities and limitations](docs/status.md) — what the preview
  supports and where to be cautious.
- [Product vision](docs/principles.md) — long-term goals, not current guarantees.

### For contributors

- [Architecture reference](docs/architecture.md) — implementation and design.
- [Development guide](docs/development.md) — contributing, tests, and releases.
- [Internal backlog](docs/backlog.md) — known gaps, robustness risks, and open design questions.

## License

Apache 2.0
