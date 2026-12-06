# Contributing to labmanager

Thanks for wanting to jump in! Everything you need is in this repo: the backlog
(`PRD.json`), the build process (`Makefile`, `scripts/bootstrap.sh`), and the
execution contract (`PROMPT.md`).

## Set up

```sh
./scripts/bootstrap.sh   # Alpine-first; other distros: see the script's output
make build               # bin/labmanagerd + bin/labmanagerctl
make check               # must pass before you submit anything
```

No bare-metal hardware is needed: the project is QEMU/emulation-first
(QEMU+OVMF guests, loopback devices, fixture images).

## Pick a story

1. Open `PRD.json` and find the lowest-priority story with `"passes": false`
   (the GitHub issues mirror the same backlog — comment on one to claim it).
2. Read its `acceptance_criteria` — those are the definition of done.
3. If a criterion can't be verified in your environment (e.g. no `/dev/loop*`),
   note the workaround in `progress.txt` rather than skipping silently.

## Rules of the road

- **One story per PR.** Keep changes atomic; the story's acceptance criteria
  define the scope.
- **Per-story gates must pass:** `make vet`, `make test`, `make shellcheck`
  (plus `make -C worker check-rootfs` if you touched `worker/`).
- **Never flip `"passes": true`** unless every applicable gate exited 0 on your
  machine. Update `PRD.json` and append to `progress.txt` (commit SHA, design
  decisions, verification output) in the same PR.
- **Commit format:** `feat(US-XXX): <story title>`.
- **The six invariants are stop-ship rules.** A PR that violates any invariant
  (golden images, default images, non-fail-closed iPXE, persistent worker
  userland, re-entrant leases, SQLite on NFS/SMB) will be rejected regardless
  of test results. See the README for the full list.

## Milestone gates

At phase boundaries (after US-006, US-010, US-012) the maintainers run
`make lint`, `make test-e2e-pxe`, and `make docker`. These are not per-PR
blockers, but your story must not regress them.

## CI

GitHub Actions (`.github/workflows/ci.yml`) enforces the per-story gates on
every push and PR: `gofmt`, `go vet`, `go test -race`, `shellcheck`, and a
`PRD.json` validity check. A red CI means the story isn't done.

## Agent contributors

`PROMPT.md` is the complete execution contract for autonomous agents (Ralph
loop): one story per iteration, the same gates, the same invariants, and a
`progress.txt` entry per iteration. Human and machine contributions follow
identical rules.