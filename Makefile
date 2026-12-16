MODULE       := github.com/retyc/retycfs-k8s-csi
BINARY       := retycfs-k8s-csi
IMAGE        ?= ghcr.io/retyc/retycfs-k8s-csi:dev
# Version of the retyc-cli core library linked into the driver (go.mod), for the image label and
# the User-Agent of the API requests (retycclient.CoreVersion). Empty
# until go.mod requires it.
CORE_VERSION := $(shell go list -m -f '{{.Version}}' github.com/retyc/retyc-cli/core 2>/dev/null)
VERSION      ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
REVISION     := $(shell git rev-parse HEAD 2>/dev/null || echo unknown)
CREATED      := $(shell date -u +%Y-%m-%dT%H:%M:%SZ)
EPOCH        := $(shell date -u +%s)
LDFLAGS      := -s -w -X $(MODULE)/internal/driver.DriverVersion=$(VERSION) \
                -X $(MODULE)/internal/retycclient.CoreVersion=$(CORE_VERSION)

CHART        := charts/retycfs-csi

.PHONY: build test vet lint vulncheck clean image image-dev helm-lint helm-template helm-package \
	vm-stop vm-sync vm-load vm-helm vm-restart shell-server shell-agent e2e

## Build the driver binary (both controller and node modes)
build:
	go build -trimpath -ldflags "$(LDFLAGS)" -o $(BINARY) .

## Run tests with race detector
test:
	go test -race ./...

## Run go vet
vet:
	go vet ./...

## Run golangci-lint
lint:
	golangci-lint run ./...

vulncheck:
	govulncheck ./...

clean:
	rm -f $(BINARY)

## Build the container image (controller + node share one image, see main.go --mode), with OCI
## provenance labels from git. The driver links the retyc-cli core library (version pinned in go.mod,
## reported as the com.retyc.core.version label); the image holds no retyc binary. `VERSION=v1.0.0`
## sets the image version, `GO_TAGS=dev` builds with `-tags dev`.
image:
	docker build \
	  --build-arg RETYC_CORE_VERSION=$(or $(CORE_VERSION),unknown) $(if $(GO_TAGS),--build-arg GOFLAGS_TAGS="-tags $(GO_TAGS)") \
	  --build-arg VERSION=$(VERSION) --build-arg REVISION=$(REVISION) --build-arg CREATED=$(CREATED) \
	  -t $(IMAGE) .

## The image built with `-tags dev`, for the test VMs and the dev API (RETYC_INSECURE accepts the dev
## API's certificate, see examples/helm-values/dev-vm-values.yaml).
image-dev:
	$(MAKE) image GO_TAGS=dev

## Lint the Helm chart (values schema included), check that its mount image is the core library's release, and
## render it with and without a cluster-wide identity.
helm-lint:
	helm dependency build $(CHART)
	helm lint $(CHART)
	.github/scripts/check-cli-version.sh $(CHART)
	helm template x $(CHART) --set identity.organizationID=0190a7f4-0000-7000-8000-000000000001 >/dev/null
	helm template x $(CHART) >/dev/null
	! helm template x $(CHART) --set controller.replica=2 >/dev/null 2>&1
	! helm template x $(CHART) --set credentials.existingSecret=s >/dev/null 2>&1
	for v in dev prod; do \
		helm template x $(CHART) --set identity.organizationID=0190a7f4-0000-7000-8000-000000000001 -f examples/helm-values/$$v-vm-values.yaml >/dev/null && \
		helm template x $(CHART) --set identity.organizationID=0190a7f4-0000-7000-8000-000000000001 -f examples/helm-values/$$v-vm-values.yaml -f examples/helm-values/redis-values.yaml >/dev/null || exit 1; \
	done
	helm template x $(CHART) --show-only templates/controller-deployment.yaml | grep -q 'type: Recreate'
	! helm template x $(CHART) --set controller.replicas=3 --show-only templates/controller-deployment.yaml | grep -q 'strategy:'
	! helm template x $(CHART) | grep -q 'component: web'
	helm template x $(CHART) --set web.enabled=true --set web.ingress.enabled=true --set-json 'web.networkPolicy.from=[{"podSelector":{}}]' --show-only templates/web-deployment.yaml | grep -q -- '--web-allowed-hosts=localhost,127.0.0.1,::1,retycfs.example.com'
	helm template x $(CHART) --set web.enabled=true --show-only templates/web-networkpolicy.yaml | grep -q 'ingress: \[\]'
	! helm template x $(CHART) --set web.enabled=true --set web.ingress.enabled=true >/dev/null 2>&1
	! helm template x $(CHART) --set web.enabled=true --set web.httpRoute.enabled=true --set 'web.httpRoute.parentRefs[0].name=gw' >/dev/null 2>&1

## Render the chart with default values to stdout.
helm-template:
	helm template retycfs-csi $(CHART) -n retycfs-system

## Package the chart into dist/.
helm-package:
	helm package $(CHART) -d dist

## ---------------------------------------------------------------------------------------------
## The test cluster: k3s in Incus VMs, the server retycfs-csi and, in multi mode, the agent
## retycfs-csi-agent. OpenTofu creates and deletes them (vm/main.tf, doc/testing.md); the targets
## below only use them. Nothing here talks to the cluster from the host: every target goes through
## `incus exec` in the server, as root.
##
## The cluster's settings: vm/.env, then vm/.env.local over it (not versioned); `make vm-helm
## CLUSTER_CHART=prod` overrides both for one run, the shell environment never does. Read line by
## line rather than included: make would expand a `$` of the credentials.
##   CLUSTER_CHART  dev (this repo's chart, the image of make image-dev) or prod (the published chart)
##   CLUSTER_MODE   multi (server + agent, Redis cache) or single (server alone, memory cache)
##   RETYC_ORGANIZATION_ID  organization of the cluster-wide identity (empty: tenants only)
VM_ENV_FILES := vm/.env $(wildcard vm/.env.local)
vm_env = $(shell sed -n 's/^$(1)=//p' $(VM_ENV_FILES) | tail -n 1)
CLUSTER_CHART := $(call vm_env,CLUSTER_CHART)
CLUSTER_MODE := $(call vm_env,CLUSTER_MODE)
RETYC_ORGANIZATION_ID := $(call vm_env,RETYC_ORGANIZATION_ID)
VM_NAMESPACE := retycfs-system

VM_SERVER := retycfs-csi
VM_AGENT := retycfs-csi-agent
VM_NODES := $(VM_SERVER) $(if $(filter multi,$(CLUSTER_MODE)),$(VM_AGENT))
# A shell in the server, where kubectl and helm reach k3s.
VM_SH = incus exec $(VM_SERVER) --env KUBECONFIG=/etc/rancher/k3s/k3s.yaml -- bash -c
# Where vm-sync copies this repo in the server.
VM_SRC := /src
VM_CHART_REPO ?= https://retyc.github.io/retycfs-k8s-csi
VM_VALUES ?= examples/helm-values/$(CLUSTER_CHART)-vm-values.yaml $(if $(filter multi,$(CLUSTER_MODE)),examples/helm-values/redis-values.yaml)
# An optional values file of your own (`make vm-helm VALUES=~/my-values.yaml`), anywhere on the host:
# pushed into the server and applied last, over VM_VALUES.
VALUES ?=
VM_USER_VALUES := /root/retycfs-user-values.yaml
VM_HELM_VALUES = $(VM_VALUES:%=-f $(VM_SRC)/%) $(if $(VALUES),-f $(VM_USER_VALUES))
VM_CHECK = @case "$(CLUSTER_CHART)/$(CLUSTER_MODE)" in dev/multi|dev/single|prod/multi|prod/single) ;; \
	*) echo "CLUSTER_CHART must be dev or prod and CLUSTER_MODE multi or single (vm/.env, vm/.env.local), not '$(CLUSTER_CHART)' and '$(CLUSTER_MODE)'"; exit 1 ;; esac

## Shut the VMs down, keeping them: OpenTofu applies running=false (vm/main.tf) once its plan is
## confirmed. `cd vm && tofu apply` starts them again.
vm-stop:
	cd vm && tofu apply -var running=false

## A root shell in the server (kubectl and helm ready) or in the agent.
shell-server:
	incus shell $(VM_SERVER)

shell-agent:
	incus shell $(VM_AGENT)

## Copy this repo into the server, at $(VM_SRC), replacing the previous copy: neither .git, nor the
## builds, nor OpenTofu's files, nor the personal settings (vm/.env.local, .env.dev).
vm-sync:
	tar -c --exclude-vcs --exclude=./.idea --exclude=./retycfs-k8s-csi --exclude=./dist \
		--exclude=./vm/.env.local --exclude=./vm/.terraform '--exclude=./vm/terraform.tfstate*' --exclude=./.env.dev . \
		| incus exec $(VM_SERVER) -- sh -c 'rm -rf $(VM_SRC) && mkdir $(VM_SRC) && tar -x -C $(VM_SRC)'

## Import the locally built image straight into each node's containerd (no registry involved).
vm-load:
	$(VM_CHECK)
	@for m in $(VM_NODES); do echo "$(IMAGE) -> $$m"; docker save $(IMAGE) | incus exec $$m -- k3s ctr images import - || exit 1; done

## Install or upgrade the chart as CLUSTER_CHART and CLUSTER_MODE say, with VM_VALUES:
## examples/helm-values/<dev|prod>-vm-values.yaml, plus examples/helm-values/redis-values.yaml in
## multi mode, then VALUES if given (a file of your own, applied last). dev installs this repo's chart
## (its Redis subchart fetched first if missing), prod the latest published one. Without
## --reuse-values: what a scenario --set is dropped.
## Typical loop: make image-dev vm-load vm-helm vm-restart
vm-helm:
	$(VM_CHECK)
	@ls $(CHART)/charts/redis-*.tgz >/dev/null 2>&1 || helm dependency build $(CHART)
	$(MAKE) --no-print-directory vm-sync
ifneq ($(VALUES),)
	incus exec $(VM_SERVER) -- sh -c 'cat > $(VM_USER_VALUES)' < $(VALUES)
endif
	$(VM_SH) "kubectl get namespace $(VM_NAMESPACE) >/dev/null 2>&1 || kubectl create namespace $(VM_NAMESPACE); kubectl label namespace $(VM_NAMESPACE) pod-security.kubernetes.io/enforce=privileged --overwrite"
	$(VM_SH) "helm upgrade --install retycfs-csi $(VM_SRC)/$(CHART) -n $(VM_NAMESPACE) $(VM_HELM_VALUES) --set identity.organizationID=$(RETYC_ORGANIZATION_ID) --wait --timeout 5m"

## Restart controller, node plugin and enroller so they pick up a freshly loaded :dev image
## (IfNotPresent + unchanged tag = no rollout on its own), and wait for them. Typical loop: make image-dev vm-load vm-restart
vm-restart:
	$(VM_SH) "if kubectl -n $(VM_NAMESPACE) get deploy/retycfs-csi-web >/dev/null 2>&1; then kubectl -n $(VM_NAMESPACE) rollout restart deploy/retycfs-csi-web; fi"
	$(VM_SH) "kubectl -n $(VM_NAMESPACE) rollout restart deploy/retycfs-csi-controller deploy/retycfs-csi-enroller ds/retycfs-csi-node && kubectl -n $(VM_NAMESPACE) rollout status deploy/retycfs-csi-controller --timeout=180s && kubectl -n $(VM_NAMESPACE) rollout status deploy/retycfs-csi-enroller --timeout=180s && kubectl -n $(VM_NAMESPACE) rollout status ds/retycfs-csi-node --timeout=180s"

## Failure scenarios against the test cluster (test/e2e, doc/testing.md): each one creates its claims
## in its own namespace, against the dev API, breaks something and checks the data and what the
## driver leaves behind. One at a time: `make e2e E2E_RUN=TestKillMountPod/sigkill`. E2E_KEEP=1 keeps
## the namespace of a failed scenario. Capped (GOMAXPROCS, -p 1): the VMs run on this machine.
E2E_RUN ?= .
e2e:
	GOMAXPROCS=2 go test -tags e2e -p 1 -count=1 -timeout 60m -v -run '$(E2E_RUN)' ./test/e2e/
