# Local kind cluster

This overlay combines the shared Kubernetes services with only the AIS producer. It does not
include the optional apps bundle, so unrelated workloads are not deployed.

Build the producer image from the repository root and load it into the existing kind cluster:

```bash
kind create cluster --name local   # omit if the local cluster already exists
docker build -f services/ais-producer/Dockerfile -t portcongestion/ais-producer:latest .
kind load docker-image portcongestion/ais-producer:latest --name local
```

Create `.env` from `.env.example` and enter a valid `AISSTREAM_API_KEY`. Create the namespaced
secret without printing the key in manifests or command history:

```bash
kubectl --context kind-local create secret generic aisstream-secret \
  --from-file=AISSTREAM_API_KEY=<(grep '^AISSTREAM_API_KEY=' .env | cut -d= -f2-)
```

Apply and inspect the local stack:

```bash
kubectl --context kind-local apply -k infra/k8s/overlays/local
kubectl --context kind-local get pods -w
kubectl --context kind-local logs deploy/ais-producer -f
```

The producer requests 50m CPU and 128 MiB memory, with limits of 500m CPU and 256 MiB.
Readiness waits until a message has arrived within 10 minutes; liveness checks `/metrics`.

- `CreateContainerConfigError`: the `aisstream-secret` is missing or does not contain
  `AISSTREAM_API_KEY`.
- `0/1` ready: no message has arrived for 10 minutes; inspect producer logs and key validity.
- `CrashLoopBackOff` with exit code 2: the key is probably wrong.

Do not apply this overlay to the school context; school deployment is handled separately.
