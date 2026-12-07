# labmanager worker — initramfs worker lint, fixture tests, and packaging.
#
# Gates (see worker/SPEC.md §10):
#   make -C worker check          shellcheck, busybox dialect
#   make -C worker test           fixture-based harness (stubbed tools)
#   make -C worker check-rootfs   assemble build/worker.cpio.gz

SHELLCHECK ?= shellcheck
CPIO ?= cpio
GZIP ?= gzip

.PHONY: all check test check-rootfs clean

all: check-rootfs

check: ## Lint worker shell sources (busybox dialect)
	$(SHELLCHECK) --shell=busybox rootfs/init test/harness.sh

test: ## Run the fixture harness against worker/rootfs/init
	./test/harness.sh

check-rootfs: ## Build build/worker.cpio.gz from rootfs/
	@test -x rootfs/init || { echo "rootfs/init is not executable" >&2; exit 1; }
	@mkdir -p build
	@rm -f build/worker.cpio.gz
	@(cd rootfs && find . | $(CPIO) -o -H newc 2>/dev/null | $(GZIP) -n > ../build/worker.cpio.gz)
	@test -s build/worker.cpio.gz

clean:
	rm -rf build
