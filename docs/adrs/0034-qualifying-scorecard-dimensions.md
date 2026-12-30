---
title: Qualifying product scorecard dimensions independently
description: How to measure fairness, resilience, privacy and ease of use before deciding which results should block a change.
author: Collective contributors
ms.date: 2026-12-30
ms.topic: reference
keywords:
  - adr
  - scorecard
  - simulation
  - usability
estimated_reading_time: 12
subsystems:
  - Scorecard
  - Simulation
  - CLI
  - Docs
---

## Decision summary

**Measure each dimension when the evidence is available. Enforce it
only after a separate human decision.** We can find out who pays for a
faster read without waiting for a privacy study. We can count the actions
to open a page without claiming to know how long a newcomer will take.
Keep the eight dimensions and each network profile separate.

**Keep the current scorecard. Publish new evidence beside it.** For each
new measure, record unchanged behavior first, review the target and
floor separately, then decide whether to enforce the floor. A supported
safety violation blocks immediately, even without a baseline.

**Scope.** [#472 (SCX G1)](https://github.com/timfpark/collective/issues/472)
replaces joint activation of dimensions 5 through 8. Stages 3 and 4
still describe the intended coverage, not switches. This design changes
no code, workflow, protocol, scenario, baseline, threshold or active
stage. It authorizes no trial, lab or deployment.

Status: Accepted; amends [ADR 0008](./0008-scorecard-for-evaluating-changes.md)

## Why a separate report?

Suppose a change cuts total traffic but moves most uploads to one home.
The [Stage 2 scorecard](../../scorecard/README.md#status) measures total
cost, not who pays. Today the [writer](../../crates/collective-sim-cli/src/scorecard/mod.rs)
marks fairness, attack survival, privacy and ease of use `not_yet_active`.
The [threshold reader](../../crates/collective-sim-cli/src/compare/thresholds.rs)
derives status from `active_stage` and requires every active dimension
in every suite. Raising it to 3 would require three dimensions at once.
Accepting arbitrary omissions instead would let a failed read disappear.

Keep [version 1](../../crates/collective-sim-cli/docs/external/reports.md)
and `active_stage = 2` intact. Preserve the exact suite partitions,
matching dimensions across profiles, required metrics, units, floors
and worst-seed bounds for opening speed, durability, hosting cost and
edit cost (D1-D4). In both baseline and candidate a scheduled dimension
stays `active`, even on failure. Only the schedule can leave it out.
Never feed experimental results to `compare` as ordinary scores.

### The evidence contract

Use a separate canonical, sorted-key JSON report with
`report_kind: "product_evidence"` and `schema_version: 1`. A versioned,
reviewed plan, **not the candidate**, declares the expected rows, their
owners, support, cadence, qualification and applicable rules. Key a row
by suite, scenario or task version, profile or environment, dimension,
metric and, where applicable, cohort and experimental arm. A cohort is
a group with similar network conditions. An arm is one version tested.

- **Identify the run.** Record revision and build, runner and simulator
  versions, plan and input hashes (including fixtures, schedules, link
  profiles and task instructions), seed set and ordered seeds or trial
  IDs. Link the corresponding Stage 2 report by digest when applicable.
- **Identify the measure.** Record definition, unit, direction, series,
  baseline and threshold references, population, window and exclusions.
  Keep exact per-seed counts, bytes, nanoseconds or numerator/denominator
  pairs, coverage, replay fingerprints, censoring and failure reasons.
  Publish only bounded, sanitized evidence, not keys, addresses, personal
  details or raw observer logs.
- **Validate before comparing.** Reject unknown versions, duplicate,
  missing or unexpected rows, incompatible inputs, invalid counts,
  truncated audits and inconsistent summaries. Recompute from raw values.
  An empty denominator is `null` with a reason, never a measured zero.
  Keep failed attempts in the population. Mark a percentile censored
  when too few attempts finished to support it.

Keep the plan's `qualification` separate from this run's `outcome`.
For example, `enforced` plus `missing` is still enforced.

| Field | State | Meaning and consequence |
| --- | --- | --- |
| Qualification | `unsupported` | The capability is not implemented or observable here. Explain why. No run, value, comparison or pass. |
| Qualification | `advisory` | Publish observations and comparable changes. No binding performance limit or target claim. |
| Qualification | `baselined` | A reviewed, fixed reference exists. Show differences and trial threshold verdicts, not an enforced pass. |
| Qualification | `enforced` | The named gate requires valid evidence and applies a reviewed floor. |
| Outcome | `not_scheduled` | Supported, but not due at this gate, for example a human trial on a pull request (PR). Never inferred from absent output. |
| Outcome | `missing` / `failed` | Due but absent, or attempted and invalid, incomplete or unsuccessful. Keep the reason. Detect missing reports from the plan. |
| Outcome | `measured` | Valid observation, including an actual zero. For enforced performance, `FLOOR_FAIL` blocks, `PASS` clears the floor and `TARGET_MET` also reaches the goal. |

Missing or invalid evidence fails collection and prevents qualification.
It blocks a required gate, including a required safety audit. A valid
advisory slowdown is a warning, not a failed Stage 2 check. A safety
failure (`INVARIANT_FAIL`) always takes precedence. Never turn an active
result into an unscheduled, unsupported or inactive one.

### Migration

Introduce the validator and readers first. Run writers alongside v1 and
prove identical v1 output, decisions and exit behavior on unchanged runs.
Keep companion files out of v1 inputs. Teach local and continuous
integration (CI) summaries, `record` and `history` to read them separately
before requiring them. The combined gate requires **both** the original
comparison and every due new check. A v1-only reader can attest only to
Stage 2. Keep old records readable; incompatible changes need a new
version, not more meanings for v1 fields.
This costs a second validator and coverage checks but avoids rewriting
history or making the slowest study hold up every other measurement.

### One report, different answers

Illustrative observations, not results or proposed limits:

| Question | Observation | What to publish |
| --- | --- | --- |
| D5: Who serves the bytes? | A home has 25% of available upload capacity. It sends 80 of 200 MiB on `direct` and 50 of 200 MiB on `tor`, with the same capacity share. | `advisory`: 40% / 25% = 1.6 times its share on direct; 1.0 on simulated Tor. No combined score. |
| D6: Did readers finish? | One of 20 required degraded runs is absent. | `missing`: no comparison on the surviving 19 pairs. |
| D7: Can observers identify readers? | A supported audit inspected 120 of 120 emissions with no violations. No reader estimator exists yet. | Report the audit separately. Traceability is `unsupported`, not 0%. |
| D8: Can a visitor open the page? | On Linux, install, copy one link, `join`, then `open` at the prompt. Exact bytes and verification match. | Publish four `advisory` Day-1 actions on loopback. Human time is not scheduled. |

Publish the valid rows despite the D6 gap. If only D5 later qualifies,
losing its required Tor row blocks the gate. Neither the four actions
nor a clean audit compensates for that loss.

## What each owner measures

For D5-D7 network scenarios use separate [simulated profiles](../../scenarios/profiles/README.md):
`direct` and `tor`, plus mixed `dual` on Full and Holdout.
`dual` never replaces either. Keep the same obligations across profiles;
identify inapplicable subtests in advance, not after seeing the results.
Separate fiber, home broadband, lossy mobile, outbound-only and Tor-only
cohorts. Report sizes, eligibility and absolute costs, including failures,
not just percentages. Never average profiles, dimensions or trial types.

### D5: Fairness

Simulation owners reconcile each honest host's sent and received bytes
with [traffic accounting](../../crates/collective-sim-cli/docs/external/traffic-experiment.md),
including control, retries and drops. Record budget, inbound reachability,
online time and upload rate. Verify that observation changes neither
events nor scores. Compare verified file access and load in both homes,
not just a network total, using the [personal web workloads](../../crates/collective-sim-cli/docs/external/filesystem-experiment.md#personal-web).

Use [capacity shares](./0008-scorecard-for-evaluating-changes.md#5-fairness)
among honest inbound-capable contributors with positive budget, online
time and uplink. Divide each host's fraction of outgoing bytes by its
fraction of available upload bytes (rate times online time). Include idle
contributors. Report sleepers and readers donating nothing separately.
Exclude outbound-only hosts from direct serving shares but include
them on Tor if they can accept connections there and otherwise qualify.

Report the distribution by cohort. Protect the low end (10th percentile)
from falling and the high end (90th percentile and maximum) from rising
away from proportional service. Cap the busiest honest host's sustained
and peak utilization separately, including 60-second windows with at
least 30 seconds online. An empty group, no traffic or no qualifying
window leaves the affected measure unmeasurable, not perfectly fair.

### D6: Resilience under adverse conditions (`attack_survival`)

Simulation and host owners run a clean and a degraded arm **for each
revision and seed**. Match honest hosts, capacities, data, requests,
deadlines, churn, link draws and starting state. Isolate the declared
fault or hostile population and verify the honest schedule matches.
Use the [ADR 0012 mixes](./0012-threat-model-and-privacy-goals.md#1-simulated-attack-suite-inputs-dimension-6--attack-survival)
including 20% hostile peers on Full. Name narrower cases as such.

Keep hostile identities out of honest denominators. Show absolute D1-D5
results in both arms and their [per-seed degradation](./0008-scorecard-for-evaluating-changes.md#6-attack-survival):
degraded divided by clean for positive times and costs, signed difference
in the original unit for a zero reference, percentage-point changes for
rates. Pair those changes across revisions. D5 need not be enforced to
measure its degradation. A missing component prevents a claim about
the whole set.

Bound both absolute harm and degradation, including the worst cohort's
drop in verified read success and the fraction of online honest hosts
banned or cut off beyond the declared isolation window. Require
observable peer connectivity for isolation;
a timeout alone cannot establish it. Count missed deadlines and late
work separately. A missed recovery deadline fails even if later reads
succeed. Killing reads to save bytes is not a gain.

Host and reader owners also check synthetic retained editions offline,
with zero peer requests. Where supported, require authorized reads to
work and zero unauthorized decryptions of new edits or unshared data,
including by revoked readers and blind helpers. Reject confidentiality
downgrades. [Forward revocation](./0010-read-access-control-key-distribution-and-revocation.md)
does not erase access to old bytes.

### D7: Privacy

**Protocol owners audit every emission.** In a bounded scenario inspect
100% of events across all hosts, including drops, streams, visible links,
dials and connection reuse. Reconcile counts with independent transport
counters. Exercise each supported rule with positive and negative
controls. The [four ADR 0012 audits](./0012-threat-model-and-privacy-goals.md#2a-deterministic-network-wide-protocol-hygiene-audits)
allow zero private disclosures outside the pool, identity or endpoint
overlap, key or pin leaks, or circuit or connection isolation violations.
Tor-only traffic allows zero direct dials. A coverage gap fails the audit.
The [scoped reconnect experiment](../../crates/collective-sim-cli/docs/external/reconnect-experiment.md#audit-every-scoped-emission)
does not certify other protocols.

**Privacy reviewers assess estimates separately.** Freeze a versioned
[observer](./0012-threat-model-and-privacy-goals.md#2b-sampled-passive-observer-attribution-estimators)
on disjoint calibration seeds with at most 5% false attributions among
predictions. Sample 10% of peers (20% for protected stress). Use only
what those peers can observe, never the audit or simulator truth. Score
against truth only after predictions are fixed. Report correct guesses
as a fraction of predictions (precision) and of all eligible events
(recall), including unseen events and abstentions in the latter.
No predictions means undefined precision, not proof of anonymity.

Set separate upper bounds for traceable remote reads, cross-collection
holder links (eligible `tor` and `dual` scopes) and publisher attribution.
Show all-read exposure and median anonymity set beside remote reads.
Require enough eligible events and predictions to validate each estimate.
Failed calibration, empty populations or missing independent security
review cannot qualify a privacy target. Simulation cannot establish
real-world anonymity.

### D8: Ease of use

Command-line interface (CLI) owners run [versioned tasks](./0011-user-walkthrough-and-day-1-day-2-workflows.md#anti-gaming-ci-rules)
with the real executable on a clean account. Count actions actually
performed by each user: install, each separate value transferred, setup,
configuration, commands including prompt commands, confirmations and
file opens. Count `open` once. Never trust a declared total, hide work
in a script or preconfigure the visitor. Keep publisher setup separate.
Check exact file bytes on standard output and the verified root on
standard error against the expected citation.

Score the [public preview](../../crates/collective-cli/docs/external/README.md#four-step-quickstart)
separately on Linux and macOS on same-machine loopback, not as a simulated
network or a two-computer install. Check [consent and shutdown](./0019-cli-sessions-and-hosting-consent.md):
reading donates 0 B and serves nothing. Check refusal, explicit sharing,
withdrawal and owner exit. With [two joins](./0028-browsing-joined-collections.md),
leaving one must preserve the other and any independent share. No secret
arguments or output, unwanted listener, wrong snapshot or unapproved
traffic. For future offline phases, close connections and require zero
peer requests across all transports.

Bound actions per successful task. A broken task is a failure, never a
shorter path. Human facilitators separately measure completion and time
with [at least five newcomers](./0011-user-walkthrough-and-day-1-day-2-workflows.md#pairing-with-milestone-human-usability-trials)
on clean machines using only published instructions. Keep every attempt.
Assisted or failed Day-1 trials count as incomplete and rank beyond the
900-second cap for the median. Report censoring, completion fraction and
friction by step. Review a minimum completion rate and maximum human time
separately from the action limit. No trial means no human time estimate.

## When to run and when to stop

Keep every existing floor, recovery and convergence check. On **every
seed**, require zero corrupt acceptance, live or durable storage budget
violations and pinned evictions. Repeat each simulation with the same
seed and require identical trace fingerprints and measurements. Replay
is not another sample. Apply supported correctness, confidentiality,
consent and connection isolation rules immediately, even on advisory runs.
Stop on a violation; never wait for statistical significance.

| Gate | Required evidence and limits |
| --- | --- |
| PR Smoke | Keep both existing scenarios, five paired seeds, both profiles, replay and comparison. Include any new small fixtures, audits and task checks in the **same combined 120-second wall-clock budget**. Demonstrate headroom first. Defer new work that cannot fit; never drop coverage or extend the timeout. |
| Nightly or on demand | Exercise larger non-protected workloads, cohort pairs, observer samples and CLI tasks. Publish gaps, comparable regressions and costs against a pinned reference. Preserve failed attempts. No automatic promotion, moving baseline or acceptance verdict. |
| Full ADR | Run ordinary suites and candidate workloads separately. Use 20 paired seeds per simulated profile, more for small effects. Freeze the candidate, inputs, analysis and Full results before protected evaluation. |
| [Protected Holdout](../../scenarios/holdout/README.md) | Human-controlled acceptance or milestone gate only. Never schedule it, use it for tuning or run it in Smoke, Full, default tests or `./tools/check`. Check the 20 locked disjoint seeds and a fresh disjoint CI batch separately. Record draws afterward; replay is not fresh evidence. |
| Human and real-machine validation | Separately authorized milestone work on the named build, tasks and equipment. Keep sanitized records of conditions, outcomes, failures and review. No automatic lab, live Tor or off-machine run. |

For simulated promotion require coverage in Smoke, Full and protected
acceptance, including all applicable profiles. Both protected batches
must clear every active floor and preserve the direction of claimed Full
gains. A reversal rejects the change. Never redraw to get a pass. Move
a discovered defect into Full and replace its protected case under
human review in a standalone re-baseline.

## How a measure earns a floor

1. **Predeclare the question.** Before inspecting candidates, name the
   primary measure, direction, control, populations, minimum sample sizes,
   deadlines, paired inputs, guardrails and smallest useful absolute or
   relative effect in user units. For example, require five percentage
   points less peak upload use without losing successful reads. This is
   an illustrative effect, not a target. Do not pick a winner from a
   sweep after the fact.
2. **Lock the initial baseline alone.** On unchanged product behavior,
   demonstrate repeatability, representative demand, complete coverage
   and sensitivity to known failures. Commit the canonical reference,
   inputs and limitations in a standalone PR before tuning, even if the
   results are poor. Do not set a performance threshold in that PR.
3. **Review thresholds in a second PR.** Show absolute user costs, spread,
   worst cases, measurement noise, supported platforms and independent
   evidence relevant to the claim. Justify a good-enough **target** from
   user needs and a minimum acceptable **floor** from the baseline with
   narrow, explained tolerance. Set them per metric, workload, profile
   and protected cohort. Test proposed limits on known regressions and
   neutral runs. No credible target means stay baselined.
4. **Decide promotion separately.** Human reviewers record the scope,
   evidence, exceptions, owner and rollback for this dimension only.
   Require the applicable gates above, including human trials for Day-1
   usability. Enforce only named rows. Ratchet floors after accepted
   lasting gains. Disclose every within-floor trade-off and why it is
   worth its absolute cost.

For simulation, match ordered seeds and input identities exactly. Show
nearest-rank median, middle half and worst seed. Enforce median floors
and reliability worst-seed bounds; without a worst bound warn when over
10% of seeds breach the floor. Active nulls fail. For a gain use the
median of **paired differences**, not the difference of medians. Require
the declared effect, a deterministic 95% paired bootstrap interval
(10,000 resamples, pinned seed) excluding zero in the right direction
and two-sided Wilcoxon `p < 0.05` per [ADR 0008](./0008-scorecard-for-evaluating-changes.md#paired-seed-policy-and-separating-signal-from-noise).
Do not count requests, replays or repeated file contents as independent
seeds. Compare CLI tasks under matched conditions, not as simulated seeds.

**Incomplete** means evidence is missing, censored for the claim,
incompatible or too weak. **No-go** means a safety, floor or required
acceptance check failed. Neither permits promotion. Retain the evidence
and last approved policy. Revert a harmful change; for a broken scorer
restore the last validated reader, plan and reference together. If that
cannot preserve coverage, stop the gate pending separate human review.
Never silently demote a row or reset a floor to clear a failure.

### Keep changed work out of the gain column

Audit against the **previous** floors before replacing a reference.
Show old and new absolute values, breaches and tolerances side by side
per profile. A new reference cannot excuse a previous-floor failure.
[Re-baseline audit mode](../../crates/collective-sim-cli/docs/external/reports.md#comparison---json-out)
allows provenance drift, not skipped floors or incompatible units. When
incompatible, run each series against its own rules and explain the gap.
Never mix a workload, profile or simulator re-baseline or a proposed
limit revision with a protocol or storage change.

- [#418](../../scorecard/baselines/README.md#namespaced-fixture-re-baseline)
  changed fixture bytes despite identical manifests, profiles and seeds.
  On direct Smoke edits, median wire bytes per useful byte rose from
  1.673 to 1.764, still within the previous ceiling of 1.780. The new
  ceiling of 1.876 preserved roughly 6.4% headroom. Record that cost
  and an explicit `rebaseline_id`, not a protocol gain. Never scale
  hard zeroes away.
- [#217](../../scorecard/records/fsx-13/README.md) found promising individual
  choices but rejected their combination. An insertion wrote 86,615
  instead of 8,411,476 bytes, but a full listing took nine requests
  instead of one. Unsupported inputs had no timings. Test the combination;
  passing ordinary suites on unchanged defaults does not qualify it.

Follow the [milestone workflow](../../scorecard/records/README.md).
Link each approved snapshot to its predecessor in the same suite. Mark
activation, unit, formula (`definition_id` and `amendment`), workload,
profile, simulator, seed or explicit re-baseline changes as `NEW SERIES`
in [generated history](../../scorecard/HISTORY.md). Mark old rows
`SUPERSEDED`. No cross-boundary delta or retrospective floor or target.
Regenerate and verify with `history --check`. Keep routine PR and nightly
outputs temporary and experiments and human reports distinct from
official milestones.

## Existing work and decisions

These are the SCX stories, not new prerequisites or approvals.

| Owner | Evidence work | Human decision |
| --- | --- | --- |
| Scorecard and CI | [G2 #476](https://github.com/timfpark/collective/issues/476) validation and comparison; [N1 #486](https://github.com/timfpark/collective/issues/486) nightly reports; [N2 #487](https://github.com/timfpark/collective/issues/487) bounded PR checks | No global promotion |
| Simulation and filesystem | [W1 #475](https://github.com/timfpark/collective/issues/475) blog, photos, music and video; [W2 #485](https://github.com/timfpark/collective/issues/485) verified access and two-home costs | Evidence, not a new dimension |
| D5 simulation | [F1 #471](https://github.com/timfpark/collective/issues/471) capacity and load; [F2 #477](https://github.com/timfpark/collective/issues/477) cohort scores | [Q5 #490](https://github.com/timfpark/collective/issues/490) |
| D6 simulation and host | [R1 #478](https://github.com/timfpark/collective/issues/478) pairing; [R2 #479](https://github.com/timfpark/collective/issues/479) degradation and isolation; [R3 #480](https://github.com/timfpark/collective/issues/480) access and revocation | [Q6 #491](https://github.com/timfpark/collective/issues/491) |
| D7 protocol and privacy | [P1 #473](https://github.com/timfpark/collective/issues/473) audits; [P2 #481](https://github.com/timfpark/collective/issues/481) reader estimates; [P3 #482](https://github.com/timfpark/collective/issues/482) holder and publisher estimates | [Q7 #492](https://github.com/timfpark/collective/issues/492) |
| D8 CLI and facilitators | [U1 #474](https://github.com/timfpark/collective/issues/474) tasks; [U2 #483](https://github.com/timfpark/collective/issues/483) reader, consent and stop; [U3 #484](https://github.com/timfpark/collective/issues/484) trial records; [U4 #488](https://github.com/timfpark/collective/issues/488) two joins; [U5 #489](https://github.com/timfpark/collective/issues/489) offline authoring | [Q8 #493](https://github.com/timfpark/collective/issues/493) Day 1 only |

Keep human trials [#209](https://github.com/timfpark/collective/issues/209)
(first visit), [#432](https://github.com/timfpark/collective/issues/432)
(navigation) and [#362](https://github.com/timfpark/collective/issues/362)
(authoring) distinct. Wait for [working folders](./0023-working-folders-and-local-editions.md),
offline restart [#358](https://github.com/timfpark/collective/issues/358)
and interrupted saves [#359](https://github.com/timfpark/collective/issues/359)
before scoring durable history and selected-edition sharing. A cache
hit is not retention. Leave unimplemented publication, private invites,
mounts, live Tor and censorship resistance unmeasured. Synthetic cases
cannot stand in for those features.

Keep [authorization](./0032-collective-0-1-acceptance.md#who-can-authorize-a-run)
separate for direct two-machine calibration
[#234](https://github.com/timfpark/collective/issues/234) and real store,
key service, power-loss and scanner checks
[#388](https://github.com/timfpark/collective/issues/388). Neither CI
duration nor [developer experience](./0024-engineering-health.md)
([#444](https://github.com/timfpark/collective/issues/444),
[#445](https://github.com/timfpark/collective/issues/445),
[#446](https://github.com/timfpark/collective/issues/446),
[#447](https://github.com/timfpark/collective/issues/447),
[#448](https://github.com/timfpark/collective/issues/448)) belongs in
the product score or measures human task time.
