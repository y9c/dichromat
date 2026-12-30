# LITMUS build and packaging

# Project Naming
NAME=litmus
VERSION=$(shell cat VERSION)
DOCKER_ORG=y9c
DOCKER_IMAGE=ghcr.io/$(DOCKER_ORG)/$(NAME)

# Files
SIF_COMPRESSION ?= -comp zstd -Xcompression-level 19 -b 256K
SIF_FILE ?= dist/$(NAME).sif
ARCHIVE=litmus-$(VERSION)-$(shell git rev-parse --short HEAD)
DEF_FILE=$(NAME).def
DOCKER_FILE=Dockerfile

# Cluster Environment
APPTAINER ?= apptainer

.PHONY: all help def docker-build docker-push sif build clean test

all: sif ## Build the final .sif image

# --- Docker Targets ---

docker-build: ## Build the Docker image locally
	docker build -t $(NAME):latest -t $(DOCKER_IMAGE):latest -t $(DOCKER_IMAGE):$(VERSION) .

docker-push: ## Push the Docker image to GitHub Container Registry (GHCR)
	docker push $(DOCKER_IMAGE):latest
	docker push $(DOCKER_IMAGE):$(VERSION)

# --- Apptainer Targets ---

# Generate Apptainer definition file from Dockerfile using uvx spython
def: $(DOCKER_FILE) ## Convert Dockerfile to Apptainer definition file (.def)
	uvx spython recipe $(DOCKER_FILE) > $(DEF_FILE)

# Use the same compression and source checks for tagged and nightly builds.
.PHONY: package-sif verify-sif
package-sif:
	@case "$$DOCKER_IMAGE_URI" in docker://*@sha256:*) ;; *) echo "Expected a digest-pinned Docker URI" >&2; exit 1;; esac
	mkdir -p "$(dir $(SIF_FILE))"
	$(APPTAINER) build --mksquashfs-args '$(SIF_COMPRESSION)' "$(SIF_FILE)" "$$DOCKER_IMAGE_URI"
	$(MAKE) verify-sif

verify-sif:
	$(APPTAINER) exec --cleanenv -B "$(CURDIR)/tests/release:/checks:ro" "$(SIF_FILE)" python /checks/verify_sif.py < docker/requirements.txt
	@set -e; manifest=$$(mktemp); trap 'rm -f "$$manifest"' EXIT; \
	sha256sum Snakefile VERSION default.yaml src/*.py workflow/*.smk > "$$manifest"; \
	(cd docker && sha256sum entrypoint) >> "$$manifest"; \
	$(APPTAINER) exec --cleanenv --pwd /pipeline "$(SIF_FILE)" sha256sum -c - < "$$manifest"

# Build Apptainer image (.sif) from the local Docker daemon
sif: ## Build Apptainer image (.sif) from the local Docker image
	mkdir -p $(dir $(SIF_FILE))
	$(APPTAINER) build --mksquashfs-args '$(SIF_COMPRESSION)' --force --fakeroot $(SIF_FILE) docker-daemon://$(NAME):latest

# Submit a SLURM job to build the SIF (useful for clusters without root/fakeroot)
build: def ## Submit a SLURM job to build the SIF on the cluster
	mkdir -p $(dir $(SIF_FILE))
	sbatch --cpus-per-task=64 --mem=64G --job-name=build_$(NAME) --output=build_sif_%j.log \
	    --wrap="$(APPTAINER) build --mksquashfs-args '$(SIF_COMPRESSION)' --force --fakeroot --ignore-fakeroot-command $(SIF_FILE) $(DEF_FILE)"

# --- Testing & Cleanup ---

test: ## Exercise the mapping workflow and site reports in the active environment
	python -m tests

.PHONY: package
package: ## Archive committed sources only, excluding local runs and credentials
	mkdir -p dist
	git archive --format=tar.gz --prefix=$(ARCHIVE)/ -o dist/$(ARCHIVE).tar.gz HEAD
	cd dist && shasum -a 256 $(ARCHIVE).tar.gz > $(ARCHIVE).tar.gz.sha256

clean: ## Remove intermediate build files and temporary data
	rm -f $(DEF_FILE)
	rm -rf .tmp/

help: ## Show this help message
	@echo "LITMUS build system (v$(VERSION))"
	@echo ""
	@echo "Usage: make [target]"
	@echo ""
	@echo "Targets:"
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | sort | awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-15s\033[0m %s\n", $$1, $$2}'
