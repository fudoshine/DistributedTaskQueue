# GoQueue sprint workflow

Start a Cloud task on `dev` with `Run sprint <N> through dev`. Replace `<N>` with the sprint number in [the sprint plan](docs/PLATFORM_SPRINT_PLAN.md). That request authorizes the lead to execute the selected sprint, push its branch, open its pull request and merge it into `dev` only after the gates below pass. Stop after that sprint.

For advice, planning or review, stay read-only. For a cloud-only assignment, keep changes in that workspace and return the diff. A single story or specialist assignment never authorizes a sprint merge. Respect narrower user instructions.

## 1. Plan and establish the sprint branch

1. Read the sprint goal, dependencies, story acceptance criteria, definition of done, exit criteria and linked contracts. Check the code, migrations, existing PRs and in-progress branches. Distinguish verified work from unchecked plans. Do not silently import an existing feature branch.
2. Fetch the latest `origin/dev` in a clean checkout. Create `sprint/<N>` from that commit. If the branch or its PR already exists, inspect it and resume the same work. Stop on a conflicting scope, a missing base or a dirty checkout with unrelated changes. Never reset someone else's work.
3. Record base and head SHAs. Map each required story to its owner, dependencies, files, acceptance tests and status. Work in dependency order. Mark blocked items explicitly and continue independent work.

## 2. Run the six-agent feedback loop

The lead runs this loop automatically during `Run sprint <N> through dev`. For `Run six-agent feedback`, skip branch creation and publication. Review the current revision or supplied patches, keep the source read-only unless fixes are authorized, and stop with a report.

**Lead only** — explicitly spawn the six specialist subagents below in one Cloud task. Keep their handles for follow-ups, use waves if slots are limited, and wait for each dependency. Subagents report to the lead and never spawn more agents, run Git operations that change branches, or merge. If delegation is unavailable, report the missing reviews and block the merge.

| Specialist | Input and responsibility | Send results to |
| --- | --- | --- |
| Architecture | Inspect the plan, changed paths, failure windows and acceptance criteria. Define the design and review the final integrated diff independently. | Lead and all five peers |
| Reliability | Turn failure scenarios into reproducible tests. Report failing assertions, fixture requirements, safe test commands and race results. | Lead, DevOps, Architecture |
| Performance | Measure affected paths after correctness checks. Separate submission, execution and drain time. Include load, resource limits and sample size. | Lead, Observability, Documentation |
| Observability | Check metric semantics and dashboard queries against the measured workload and failure cases. Report exact scrape targets and labels. | Lead, DevOps, Documentation |
| DevOps | Validate the service names and checks against the test requirements. Exercise CI commands on disposable services and report skips separately. | Lead, Reliability, Documentation |
| Documentation | Verify commands, guarantees and limitations against the current diff and the other agents' evidence. | Lead, Architecture and the owner of any discrepancy |

### Dispatch and feedback

1. The lead records the base SHA, candidate revision and file ownership. Start Architecture first, or reuse its verified report for that revision. Give its findings to Reliability and the implementation owner. The lead owns application fixes within the selected scope. Review each returned diff before integrating it. Keep one writer per file. No agent may edit another owner's work.
2. After implementation, have Reliability rerun its tests. Run Performance and Observability on the same candidate, in parallel where independent. Forward their actual results to one another as needed. Start DevOps after Reliability and Observability respond. Give Documentation the other five reports. If a required check fails, continue independent diagnostics and label any measurements provisional.
3. For each handoff, send the receiving agent the actual relevant findings, changed paths and test evidence. Include the candidate SHA or a digest covering uncommitted changes and new files. When workspaces differ, supply the actual diff before asking for patch verification. A summary alone cannot prove a patch works.
4. **On each response**, record finding ID, reporter, owner, severity, reproduction, revision, status and evidence. Route actionable feedback immediately to the owner. Wait for the owner to fix or explain it, then return the updated diff and rerun results to the reporter for a fresh check. Only a different reviewer can close a finding after verifying the result. Rerun affected downstream agents automatically whenever their inputs change. Reuse unchanged evidence and deduplicate by finding ID and revision.
5. For missing access, out-of-scope fixes or a repeated blocker with no new evidence, record the reason and leave the gate blocked. Do not loop on identical failures. Keep a concise record in the task and, for sprint runs, its PR so a resumed run can pick up unresolved items.
6. After all six report, verify the combined candidate per section 3. Return all dispositions, the full diff and final checks to Architecture for independent review. Reopen the loop for new findings. Missing reports, stale evidence, unresolved blockers or failed required checks prevent merge. Report each role's result, reruns and outstanding owners.

### Sprint implementation rules

- Start with a failing regression test for each bug or a behavior test for each feature. Make the smallest coherent change across callers, storage, configuration and docs. Include applicable rollout, backfill and rollback steps. Never edit deployed migrations.
- Preserve PostgreSQL as the source of truth, persisted routing, tenant isolation, UUID lease fencing, stable effect keys, transactional outbox delivery and DAG invariants. Test duplicate deliveries, retries, races and relevant crash windows. Never log secrets or payloads.
- Commit only reviewed, in-scope files on the sprint branch. Push that branch and open or update one PR from `sprint/<N>` into `dev`. Keep it in draft while work is incomplete. Include the acceptance checklist, results, risks and rollback plan.

## 3. Verify the integrated result

Use the Go version in `go.mod`. Unset inherited integration flags and database targets before starting unit tests. Format changed Go files with `gofmt`. Run the following from the repository root with fail-fast error handling in a clean test environment.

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

Inspect the output for skips and confirm the required tests actually ran. Run story-specific fault tests and benchmarks. For worker reliability tests, use their dedicated isolated fixtures and confirm the expected cases executed under `-race`. Never run packages concurrently against one destructive fixture. For protocol changes run `make proto-check` and the breaking comparison against the PR base as defined in [protocol CI](.github/workflows/proto-check.yml). Record commands, actual results and any missing evidence. A missing or skipped required check blocks the merge.

## 4. Review, fix and repeat

1. Have Architecture inspect the full diff against the current `dev` base and the sprint plan. Request file and line references, failure scenarios, severity and missing tests. Check correctness, concurrency, compatibility, migrations, operability and scope.
2. Route review findings through the feedback loop in section 2. Resolve blockers with regression coverage and recheck the integrated candidate. Keep nonblocking follow-ups visible.
3. When implementation and verification are complete, mark the PR ready for review. Obtain required human reviews and contract sign-offs from the owners specified in the plan and by branch protection. An agent review cannot supply a required human approval.

## 5. Merge and verify dev

- Confirm every required story and sprint exit criterion has evidence. Check that the PR targets `dev`, the sprint head is reviewed, current `dev` is included, all required CI and local checks passed, and required approvals are current.
- If either SHA changes, integrate the latest base on the sprint branch, rerun the integrated checks and refresh review before merging. Resolve conflicts only when the intended behavior is clear. Never force-push, bypass protections, push directly to `dev`, merge into `main` or deploy.
- Once all gates pass, merge the PR through GitHub against the verified head SHA. If a gate, permission or merge fails, leave the PR open and report the specific blocker.
- Fetch `dev`, confirm the PR's merge commit is in its history and run build and smoke tests on the merged revision. If they fail, stop further integration and report the failure with a proposed revert. Do not rewrite history.
- Return the PR link, tested and merged SHAs, story evidence, review fixes, verification results, residual risks and a short explanation of the key design decisions. Never mark an unverified sprint complete.
