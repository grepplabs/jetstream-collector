SHELL := /usr/bin/env bash
.SHELLFLAGS += -o pipefail -O extglob
.DEFAULT_GOAL := help

ROOT_DIR       = $(shell dirname $(realpath $(firstword $(MAKEFILE_LIST))))

LOCAL_IMAGE := local/jetstream-collector:local
LOCAL_SCRIPTS_DIR = $(ROOT_DIR)/scripts/local
LOCAL_CLUSTER_ROOT_DIR = $(LOCAL_SCRIPTS_DIR)/local-cluster
LOCAL_CLUSTER_NAME = jetstream-collector
LOCAL_KIND_CONFIG = $(ROOT_DIR)/kind-config-$(LOCAL_CLUSTER_NAME).yaml
LOCAL_KUBECONFIG = $(ROOT_DIR)/kubeconfig-$(LOCAL_CLUSTER_NAME)

MAKEFILE_COMMON_SKIP_TEST := 1
include ./Makefile.Common

ALL_MODULES := ./confmap/provider/openbaoprovider ./exporter/jetstreamexporter ./exporter/s3exporter ./extension/s3jetstreameventextension ./extension/s3eventresolverextension ./extension/httpstatusremapextension ./pkg/s3 ./pkg/s3event ./pkg/payloadresolver ./processor/clientmetadataprocessor ./processor/clientmetadataselector ./processor/partitionbyattrsprocessor ./processor/celpartitionprocessor ./receiver/jetstreamreceiver
GROUP ?= all
FOR_GROUP_TARGET=for-$(GROUP)-target

GOMODULES := $(ALL_MODULES)

MODSET ?= collector
COMMIT ?= HEAD
REMOTE ?= git@github.com:grepplabs/jetstream-collector.git
RELEASE_VERSION ?= $(shell awk '/^  collector:/{set=1;next} set && /^  [^ ]/{exit} set && /version:/{print $$2;exit}' versions.yaml)
VERSIONSCHECK_GITHUB_REPO ?= grepplabs/jetstream-collector
VERSIONSCHECK_ARGS ?=

##@ General

.PHONY: help
help: ## display this help.
	@awk 'BEGIN {FS = ":.*##"; printf "\nUsage:\n  make \033[36m<target>\033[0m\n"} /^[a-zA-Z_0-9-]+:.*?##/ { printf "  \033[36m%-15s\033[0m %s\n", $$1, $$2 } /^##@/ { printf "\n\033[1m%s\033[0m\n", substr($$0, 5) } ' $(MAKEFILE_LIST)


##@ Build

build-distributions: ## Build collector distributions as Docker images
	docker build -f distributions/jetstream-collector/Dockerfile . -t $(LOCAL_IMAGE)

.PHONY: $(GOMODULES)
$(GOMODULES):
	@:
	$(MAKE) -C $@ $(TARGET)

.PHONY: for-all-target
for-all-target: $(GOMODULES)

.PHONY: gotest
gotest:
	@$(MAKE) $(FOR_GROUP_TARGET) TARGET="test"

.PHONY: gotidy
gotidy:
	@$(MAKE) $(FOR_GROUP_TARGET) TARGET="tidy"

.PHONY: test
test: gotest

##@ Release

.PHONY: multimod-verify
multimod-verify: $(MULTIMOD) ## validate module release sets and versions
	$(MULTIMOD) verify

.PHONY: multimod-prerelease
multimod-prerelease: multimod-verify versionscheck ## prepare a prerelease branch from versions.yaml
	$(MULTIMOD) prerelease -v ./versions.yaml -m $(MODSET)

.PHONY: push-prerelease-branch
push-prerelease-branch: ## push the current prerelease branch after review
	git push -u $(REMOTE) HEAD

.PHONY: push-tags
push-tags: multimod-verify versionscheck ## create and push tags for MODSET (default: collector)
	@set -e; \
	tags=`git tag --list '*/$(RELEASE_VERSION)'`; \
	if [ -z "$$tags" ]; then \
		tags=`$(MULTIMOD) tag -m $(MODSET) -c $(COMMIT) --print-tags 2>&1 | awk 'NF == 1 && /\/v[0-9]/'`; \
	fi; \
	if [ -n "$$tags" ]; then \
		git push $(REMOTE) $$tags; \
	fi

.PHONY: push-release-tag
push-release-tag: multimod-verify ## create and push the product release tag after module tags
	git tag -a $(RELEASE_VERSION) -m "Release $(RELEASE_VERSION)" $(COMMIT)
	git push $(REMOTE) $(RELEASE_VERSION)

.PHONY: push-release
push-release: ## push module tags and then the product tag for COMMIT
	$(MAKE) push-tags MODSET=$(MODSET) COMMIT=$(COMMIT) REMOTE=$(REMOTE)
	$(MAKE) push-release-tag MODSET=$(MODSET) RELEASE_VERSION=$(RELEASE_VERSION) COMMIT=$(COMMIT) REMOTE=$(REMOTE)

.PHONY: release
release: ## prepare, commit, branch, and publish a release (VERSION=vX.Y.Z)
	@if [ -z "$(VERSION)" ]; then \
		echo "usage: make release VERSION=vX.Y.Z"; exit 1; \
	fi
	@set -e; \
	if [ -n "$$(git status --porcelain)" ]; then \
		echo "working tree must be clean before release"; exit 1; \
	fi; \
	if [ -z "$$(git branch --show-current)" ]; then \
		echo "release must start from a branch"; exit 1; \
	fi; \
	read -r -p "Prepare release $(VERSION)? [y/N] " confirm; \
	case "$$confirm" in y|Y|yes|YES) ;; *) echo "Aborted."; exit 1 ;; esac; \
	if [ "$(VERSION)" != "$(RELEASE_VERSION)" ]; then \
		sed -i 's/^    version: .*/    version: $(VERSION)/' versions.yaml; \
	fi; \
	if ! $(MAKE) multimod-verify || ! $(MAKE) versionscheck; then \
		git restore -- versions.yaml; exit 1; \
	fi; \
	if [ "$(VERSION)" != "$(RELEASE_VERSION)" ]; then \
		git add versions.yaml; \
		git commit -m "prepare release $(VERSION)"; \
	fi; \
	$(MAKE) multimod-prerelease; \
	git switch prerelease_$(MODSET)_$(VERSION); \
	$(MAKE) push-prerelease-branch REMOTE=$(REMOTE); \
	read -r -p "Publish release $(VERSION) tags? [y/N] " confirm; \
	case "$$confirm" in y|Y|yes|YES) ;; *) echo "Prepared branch pushed; release tags not published."; exit 1 ;; esac; \
	$(MAKE) push-release MODSET=$(MODSET) RELEASE_VERSION=$(VERSION) COMMIT=HEAD REMOTE=$(REMOTE)

.PHONY: versionscheck
versionscheck: ## require versions.yaml version to exceed every existing repository tag
	$(GOCMD) run -C internal/versionscheck . -versions $(ROOT_DIR)/versions.yaml -github-repo $(VERSIONSCHECK_GITHUB_REPO) -module-key $(MODSET) $(VERSIONSCHECK_ARGS)

##@ Run NATS compose

.PHONY: start-nats-compose
start-nats-compose: ## start NATS server
	docker compose -f scripts/nats-compose/docker-compose.yaml up -d --force-recreate --wait

.PHONY: stop-nats-compose
stop-nats-compose: ## stop NATS server
	docker compose -f scripts/nats-compose/docker-compose.yaml down --volumes

##@ Run OpenBao compose

.PHONY: start-openbao-compose
start-openbao-compose: ## start OpenBao server
	docker compose -f scripts/openbao-compose/docker-compose.yaml up -d --force-recreate --wait

.PHONY: stop-openbao-compose
stop-openbao-compose: ## stop OpenBao server
	docker compose -f scripts/openbao-compose/docker-compose.yaml down --volumes

##@ Run SeaweedFS S3 compose

.PHONY: start-seaweedfs-compose
start-seaweedfs-compose: ## start SeaweedFS S3-compatible server
	docker compose -f scripts/seaweedfs-compose/docker-compose.yaml up -d --force-recreate --wait

.PHONY: stop-seaweedfs-compose
stop-seaweedfs-compose: ## stop SeaweedFS S3-compatible server
	docker compose -f scripts/seaweedfs-compose/docker-compose.yaml down --volumes

##@ Local cluster

.PHONY: local-cluster-create
local-cluster-create:  ## create local kind cluster
	USER_HOME="$(HOME)" yq 'with(.nodes[].extraMounts; . += [{"containerPath": "/var/lib/kubelet/config.json", "hostPath": strenv(USER_HOME) + "/.docker/config.json"}])' \
		< "$(LOCAL_CLUSTER_ROOT_DIR)/kind-config.yaml" > "$(LOCAL_KIND_CONFIG)"
	kind create cluster --name "${LOCAL_CLUSTER_NAME}" --config "${LOCAL_KIND_CONFIG}" --kubeconfig "${LOCAL_KUBECONFIG}" \
	  || (echo "Cluster may already exist, waiting for it to become ready..."; \
		  KUBECONFIG="${LOCAL_KUBECONFIG}" kubectl wait --for=condition=Ready nodes --all --timeout=120s)

.PHONY: local-cluster-delete
local-cluster-delete:  ## delete local kind cluster
	rm -f $(LOCAL_KIND_CONFIG)
	rm -f $(LOCAL_KUBECONFIG)
	kind delete cluster --name $(LOCAL_CLUSTER_NAME)


.PHONY: local-apply
local-apply: export KUBECONFIG=$(LOCAL_KUBECONFIG)
local-apply:
	kind load docker-image --name ${LOCAL_CLUSTER_NAME} $(LOCAL_IMAGE)
	@echo "install crds"
	kubectl kustomize $(LOCAL_SCRIPTS_DIR)/crds --enable-helm | kubectl apply --server-side=true -f -

	@echo "install cert-manager"
	kubectl kustomize $(LOCAL_SCRIPTS_DIR)/cert-manager --enable-helm | kubectl apply --server-side=true --force-conflicts -f -
	kubectl wait --for=condition=available deployment --all -A --timeout=300s

	@echo "install nats"
	kubectl kustomize $(LOCAL_SCRIPTS_DIR)/nats --enable-helm | kubectl apply --server-side=true --force-conflicts -f -
	kubectl wait --for=condition=available deployment --all -A --timeout=300s

	@echo "install nack"
	kubectl kustomize $(LOCAL_SCRIPTS_DIR)/nack --enable-helm | kubectl apply --server-side=true --force-conflicts -f -
	kubectl wait --for=condition=available deployment --all -A --timeout=300s

	@echo "install seaweedfs/s3"
	kubectl kustomize $(LOCAL_SCRIPTS_DIR)/seaweedfs-operator/ --enable-helm | kubectl apply --server-side=true -f -
	kubectl wait --for=condition=available deployment --all -n seaweedfs-operator --timeout=300s
	$(MAKE) wait-seaweedfs-webhook-ca
	kubectl kustomize $(LOCAL_SCRIPTS_DIR)/seaweedfs-cluster/ --enable-helm | kubectl apply --server-side=true -f -
	$(MAKE) wait-seaweedfs-cluster

	@echo "install opentelemetry-operator"
	kubectl kustomize $(LOCAL_SCRIPTS_DIR)/opentelemetry-operator --enable-helm | kubectl apply --server-side=true --force-conflicts -f -
	kubectl wait --for=condition=available deployment --all -A --timeout=300s

	@echo "all cluster resources"
	kubectl kustomize $(LOCAL_CLUSTER_ROOT_DIR) --enable-helm | kubectl apply --server-side=true --force-conflicts -f -
	$(MAKE) create-secrets
	kubectl wait --for=condition=available deployment --all -A --timeout=300s
	$(MAKE) create-link-collectors
	$(MAKE) create-router-collectors

.PHONY: create-link-collectors
create-link-collectors: export KUBECONFIG=$(LOCAL_KUBECONFIG)
create-link-collectors:
	helm upgrade --install collectors-link --namespace collectors $(LOCAL_CLUSTER_ROOT_DIR)/../collectors-link


.PHONY: create-router-collectors
create-router-collectors: export KUBECONFIG=$(LOCAL_KUBECONFIG)
create-router-collectors:
	helm upgrade --install collectors-router --namespace collectors $(LOCAL_CLUSTER_ROOT_DIR)/../collectors-router

.PHONY: create-collectors
create-collectors: export KUBECONFIG=$(LOCAL_KUBECONFIG)
create-collectors:
	kubectl kustomize $(LOCAL_SCRIPTS_DIR)/collectors/ --enable-helm | kubectl apply --server-side=true -f -
	kubectl delete pods -n collectors --all
	kubectl wait --for=condition=available deployment --all -A --timeout=300s

.PHONY: local-deploy
local-deploy: export KUBECONFIG=$(LOCAL_KUBECONFIG)
local-deploy: build-distributions local-apply ## deploy to local kind cluster
	kubectl delete pods -n collectors --all
	kubectl wait --for=condition=available deployment --all -A --timeout=300s


ENV_FILE := .env
create-external-secrets: export KUBECONFIG=$(LOCAL_KUBECONFIG)
create-external-secrets:
	kubectl -n collectors create secret generic victoriametrics \
		--from-env-file=.env \
		--dry-run=client -o yaml | kubectl apply -f -

create-secrets: export KUBECONFIG=$(LOCAL_KUBECONFIG)
create-secrets:
	kubectl -n collectors create secret generic victoriametrics \
		--from-literal=VICTORIAMETRICS_ENDPOINT=http://victoria-metrics-single-server.victoria-metrics-single.svc:8428/opentelemetry/v1/metrics \
		--from-literal=VICTORIAMETRICS_USERNAME=dummy \
		--from-literal=VICTORIAMETRICS_PASSWORD=dummy \
		--dry-run=client -o yaml | kubectl apply -f -

.PHONY: local-init
local-init: local-cluster-create local-deploy ## init local cluster

##@ seaweedfs

.PHONY: wait-seaweedfs-webhook-ca
wait-seaweedfs-webhook-ca: export KUBECONFIG=$(LOCAL_KUBECONFIG)
wait-seaweedfs-webhook-ca:
	@echo "Waiting for webhook CA bundle..."
	@until [ "$$(kubectl get mutatingwebhookconfiguration \
		seaweedfs-operator-mutating-webhook-configuration \
		-o jsonpath='{.webhooks[0].clientConfig.caBundle}' | wc -c)" -gt 1 ]; do \
		echo "CA bundle not ready yet..."; \
		sleep 2; \
	done
	@echo "Webhook CA bundle ready"


wait-for-seaweedfs-cluster-resource = \
	echo "Waiting for $(1)/$(2)..."; \
	timeout=300; \
	start=$$(date +%s); \
	until kubectl get $(1) $(2) -n seaweedfs-cluster >/dev/null 2>&1; do \
		now=$$(date +%s); \
		if [ $$((now-start)) -ge $$timeout ]; then \
			echo "Timeout waiting for $(1)/$(2)"; \
			exit 1; \
		fi; \
		sleep 2; \
	done

wait-seaweedfs-cluster: export KUBECONFIG=$(LOCAL_KUBECONFIG)
wait-seaweedfs-cluster:
	@$(call wait-for-seaweedfs-cluster-resource,sts,seaweed-master)
	@$(call wait-for-seaweedfs-cluster-resource,sts,seaweed-volume)
	@$(call wait-for-seaweedfs-cluster-resource,sts,seaweed-filer)

	kubectl rollout status sts/seaweed-master -n seaweedfs-cluster --timeout=300s
	kubectl rollout status sts/seaweed-volume -n seaweedfs-cluster --timeout=300s
	kubectl rollout status sts/seaweed-filer -n seaweedfs-cluster --timeout=300s


SEAWEEDFS_URL=http://s3.seaweed.127.0.0.1.nip.io:8333

seaweedfs-list-s3: AWS_ENV=AWS_EC2_METADATA_DISABLED=true AWS_PAGER="" AWS_ACCESS_KEY_ID=admin AWS_SECRET_ACCESS_KEY=admin123
seaweedfs-list-s3:
	$(AWS_ENV) aws --endpoint-url $(SEAWEEDFS_URL) s3 ls


seaweedfs-list-backflush: AWS_ENV=AWS_EC2_METADATA_DISABLED=true AWS_PAGER="" AWS_ACCESS_KEY_ID=admin AWS_SECRET_ACCESS_KEY=admin123
seaweedfs-list-backflush:
	$(AWS_ENV) aws --endpoint-url $(SEAWEEDFS_URL) s3 ls s3://backflush --recursive | sort -k1,1 -k2,2

seaweedfs-list-loki: AWS_ENV=AWS_EC2_METADATA_DISABLED=true AWS_PAGER="" AWS_ACCESS_KEY_ID=admin AWS_SECRET_ACCESS_KEY=admin123
seaweedfs-list-loki:
	$(AWS_ENV) aws --endpoint-url $(SEAWEEDFS_URL) s3 ls s3://loki --recursive | sort -k1,1 -k2,2

seaweedfs-clean-backflush: AWS_ENV=AWS_EC2_METADATA_DISABLED=true AWS_PAGER="" AWS_ACCESS_KEY_ID=admin AWS_SECRET_ACCESS_KEY=admin123
seaweedfs-clean-backflush:
	$(AWS_ENV) aws --endpoint-url $(SEAWEEDFS_URL) s3 rm s3://backflush --recursive

seaweedfs-clean-loki: AWS_ENV=AWS_EC2_METADATA_DISABLED=true AWS_PAGER="" AWS_ACCESS_KEY_ID=admin AWS_SECRET_ACCESS_KEY=admin123
seaweedfs-clean-loki:
	$(AWS_ENV) aws --endpoint-url $(SEAWEEDFS_URL) s3 rm s3://loki --recursive


seaweedfs-clean-buckets: seaweedfs-clean-backflush seaweedfs-clean-loki


##@ loki

loki-query:
	logcli --addr=http://loki.127.0.0.1.nip.io:3100 query --limit=1000 '{service_name=~".+"}' --username=loki --password=loki123
