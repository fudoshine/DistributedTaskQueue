# GoQueue sprint workflow

Start a Cloud task on `dev` with `Run sprint <N> through dev`. Replace `<N>` with the sprint number in [the sprint plan](docs/PLATFORM_SPRINT_PLAN.md). That request authorizes the lead to execute the selected sprint, push its branch, open its pull request and merge it into `dev` only after the gates below pass. Stop after that sprint.

For advice, planning or review, stay read-only. For a cloud-only assignment, keep changes in that workspace and return the diff. A single story or specialist assignment never authorizes a sprint merge. Respect narrower user instructions.

## 1. Plan and establish the branch

1. Read the sprint goal, dependencies, story acceptance criteria, definition of done, exit criteria and linked contracts. Check the code, migrations, existing PRs and in-progress branches. Distinguish verified work from unchecked plans. Do not silently import an existing feature branch.
2. Fetch the latest `origin/dev` in a clean checkout. Create `sprint/<N>` from that commit. If the branch or its PR already exists, inspect it and resume the same work. Stop on a conflicting scope, a missing base or a dirty checkout with unrelated changes. Never reset someone else's work.
3. Record base and head SHAs. Map each required story to its owner, dependencies, files, acceptance tests and status. Work in dependency order. Mark blocked items explicitly and continue independent work.

## 2. Implement and test

- The lead owns integration. Delegate independent work to specialists when useful. Give each the same starting SHA, explicit file ownership and acceptance criteria. Keep shared files with one writer. Review each returned diff before integrating it on the sprint branch.
- Start with a failing regression test for each bug or a behavior test for each feature. Make the smallest coherent change across callers, storage, configuration and docs. Include applicable rollout, backfill and rollback steps. Never edit deployed migrations.
- Preserve PostgreSQL as the source of truth, persisted routing, tenant isolation, UUID lease fencing, stable effect keys, transactional outbox delivery and DAG invariants. Test duplicate deliveries, retries, races and relevant crash windows. Never log secrets or payloads.
- Commit only reviewed, in-scope files on the sprint branch. Push that branch and open or update one PR from `sprint/<N>` into `dev`. Keep it in draft while work is incomplete. Include the acceptance checklist, results, risks and rollback plan.

## 3. Verify the integrated result

Use the Go version in `go.mod`. Format changed Go files with `gofmt`. Run the following from the repository root with fail-fast error handling in a clean test environment.

```sh
set -eu
git diff --check origin/dev...HEAD
go mod download
go mod verify
go build ./...
go test ./...
go vet ./...
go test -race ./...
make lint
```

Provision fresh, disposable PostgreSQL and Redis instances for each run. Confirm ownership, isolation and readiness before enabling integration tests. **The repository test harness migrates and truncates tables.** Never use a developer database, shared service, production connection or fallback address. Set the two test variables only to these verified instances.

```sh
set -eu
RUN_REPOSITORY_INTEGRATION=1 TEST_POSTGRES_CONN_STRING="${TEST_POSTGRES_CONN_STRING:?}" go test -count=1 -v ./pkg/repository
RUN_REDIS_INTEGRATION=1 TEST_REDIS_ADDRESS="${TEST_REDIS_ADDRESS:?}" go test -count=1 -v ./pkg/redis
```

Inspect the output for skips and confirm the required tests actually ran. Run story-specific fault tests and benchmarks. For protocol changes run `make proto-check` and the breaking comparison against the PR base as defined in [protocol CI](.github/workflows/proto-check.yml). Record commands, actual results and any missing evidence. A missing or skipped required check blocks the merge.

## 4. Review, fix and repeat

1. Have an independent reviewer inspect the full diff against the current `dev` base and the sprint plan. Request file and line references, failure scenarios, severity and missing tests. Check correctness, concurrency, compatibility, migrations, operability and scope.
2. The implementer resolves blocking findings, adds regression coverage and reruns affected checks. Return the updated diff to the reviewer. Repeat until all blockers are resolved. Keep nonblocking follow-ups visible.
3. When implementation and verification are complete, mark the PR ready for review. Obtain required human reviews and contract sign-offs from the owners specified in the plan and by branch protection. An agent review cannot supply a required human approval.

## 5. Merge and verify dev

- Confirm every required story and sprint exit criterion has evidence. Check that the PR targets `dev`, the sprint head is reviewed, current `dev` is included, all required CI and local checks passed, and required approvals are current.
- If either SHA changes, integrate the latest base on the sprint branch, rerun the integrated checks and refresh review before merging. Resolve conflicts only when the intended behavior is clear. Never force-push, bypass protections, push directly to `dev`, merge into `main` or deploy.
- Once all gates pass, merge the PR through GitHub against the verified head SHA. If a gate, permission or merge fails, leave the PR open and report the specific blocker.
- Fetch `dev`, confirm the PR's merge commit is in its history and run build and smoke tests on the merged revision. If they fail, stop further integration and report the failure with a proposed revert. Do not rewrite history.
- Return the PR link, tested and merged SHAs, story evidence, review fixes, verification results, residual risks and a short explanation of the key design decisions. Never mark an unverified sprint complete.
