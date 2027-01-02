# Locutus Hacker News feedback summary

Summary of the Hacker News discussion on the early announcement of
[Locutus][locutus-repo] (summarized in [article.md](./article.md);
[HN item 30979002][hn-thread], posted April 10, 2022 by Freenet creator Ian
Clarke as `sanity31415`; 146 points and 59 fetched comments across 6 top-level
threads, with direct Q&A throughout from `sanity31415`).

## Context

Locutus — later renamed Freenet 1.0 (see also our
[Freenet 1.0 discussion summary][freenet-1-0-summary]) — was introduced on
Hacker News ahead of its May 2022 prototype as a Rust and WebAssembly
decentralized application platform built around Freenet's small-world DHT and
mutable cryptographic contracts. Because the thread was compact and featured
sustained technical Q&A with Ian Clarke, it surfaced clear developer questions
about persistent storage, mutable state vs. append-only logs, scalability, and
practical developer ergonomics.

## What people want

- **Mutable, moderatable state instead of pure append-only logs.** One of the
  strongest positive reactions (`traverseda`) came after Clarke confirmed that
  Locutus contracts support mutable state, parameterized instances (e.g.,
  separate chat rooms reusing one contract), automatic state merging after
  partitions, and moderator removal of multi-gigabyte spam rather than leaving
  append-only garbage behind. `traverseda` praised this combination — paired
  with solid content-addressed data handling — as "the first one that has the
  right set of features that I think it's actually useful."
- **Polished developer UX where decentralization fades into the background.**
  Practitioners (`rklaehn`, `indigochill`) argued that wide adoption depends on
  making small collaborative apps so easy to write that developers pick the
  platform even without ideological motivation — pointing to Secure
  Scuttlebutt, Dat/Hypercore, Syncthing, and CRDT + schema-evolution toolkits
  (such as Cambria and `rust-libp2p`) as promising building blocks.
- **Reliable long-term preservation against web link rot.** Commenters asked
  about archiving video and surviving vanishing blogs, videos, and tweets
  (`waynecochran`, `tough`, `Ambolia`), underscoring real demand for durable
  archiving that neither centralized websites nor pure caches solve on their
  own.
- **Client flexibility beyond web browsers.** Readers welcomed Clarke's
  confirmation (`aa-jv`, `sanity31415`) that a WebSocket API would let native
  non-browser software interact with nodes directly.
- **Language-agnostic WebAssembly / WASI portability.** Developers
  (`devmunchies`) welcomed WebAssembly contracts and hoped WASI would enable a
  lightweight, standards-based, language-neutral compilation target rather than
  heavy OS containers.
- **Open, interoperable standards and shared storage blocks.** Commenters
  pointed to adjacent work on universal secure content-addressed storage specs
  (`emacsen`) and noted similarities with Holochain/AD4M, Gun, and Algorand
  (`cropcirclbureau`, `ilaksh`).

## What people do not want

- **Unanswered bulk-storage and retention gaps.** The top comment
  (`waynecochran`) immediately questioned how decentralized apps handle large
  media (like video) compared to fast, reliable cloud providers. While Clarke's
  answer — treating Locutus as a distribution cache backed by publisher
  retention — clarified scope, it left durable decentralized storage out of
  scope (prompting others to cite Storj, Filecoin, Sia, and PeerTube).
- **Vague high-level READMEs without concrete code examples.** Engineers
  (`rklaehn`, `the_arun`) found it hard to grasp the programming model, data
  model, and sizing limits from the README alone and had to dig into test
  contracts and GitHub issues for specifics.
- **Append-only blockchains for human-readable records or DNS.** Commenters
  and Clarke alike rejected putting DNS or arbitrary text on blockchains
  (`mountainriver`, `sanity31415`, `tirpen`), noting that legally mandated
  removals (such as GDPR personal-data takedowns) can make an immutable global
  blockchain unlawful to replicate.
- **Overstating what reputation systems guarantee.** When Clarke remarked that
  spam "shouldn't be possible in the first place thanks to the reputation
  system," `webmaven` pushed back on the distinction between *impossible* and
  merely *disincentivized*.
- **Centralized community channels for a decentralization project.** Listing
  Discord and Twitter as the sole community links drew teasing and pointed
  criticism (`endisneigh`, `ocdtrekkie`), with suggestions to use IRC
  (`libera.chat`), Matrix (or a Discord-Matrix bridge), or GitHub Discussions
  so contributors do not need accounts on walled-garden platforms.
- **Confusing "federated" vs. "decentralized" claims around email and DNS.**
  Longtime self-hosters (`logifail`) pushed back on pitching decentralized
  email as novel when SMTP and DNS can already be self-hosted — sparking
  nuance around residential-IP spam filtering, DNS hierarchy, and receiver-side
  mail dependencies (`sanity31415`, `zeckalpha`).

## Key conversations

| Conversation | Share of thread | Core tension and takeaways |
| --- | --- | --- |
| Contract model, mutability, sharding, and consensus Q&A | ~24 comments | `sanity31415` explained parameterized Wasm contracts, mutable/mergeable state, small-world DHT locations (`0.0..1.0`) for organic popularity-driven caching, viral state propagation with eventual consistency, verifiable computation instead of Byzantine consensus, WebSocket client APIs, and comparisons to SAFE Network, Holochain, Algorand, and Intercoin. |
| Backend bulk storage vs. caching and developer ergonomics | ~12 comments | Whether P2P networks can store large media like video (`waynecochran`). Clarke framed Locutus as a distribution cache backed by publishers, while commenters cited Storj in production (`trappist`), Filecoin/Sia, PeerTube/Popcorn Time, web link rot (`Ambolia`), and ergonomic local-first stacks like SSB, Dat/Hypercore, Syncthing, and TLFS (`rklaehn`, `indigochill`). |
| Decentralized email, DNS, and blockchain immutability risks | ~8 comments | Debate between `logifail` and `sanity31415` over whether self-hosted SMTP + DNS is already decentralized or merely federated (and blocked by residential-IP spam defenses), plus `tirpen`'s warning that GDPR/illegal-data removal breaks append-only blockchains. |
| Discord/Twitter vs. Matrix/IRC for project community | ~8 comments | Tension between early-team convenience and network effects (`romseb`, `adg001`, `sanity31415`) versus walking the talk with open channels like Matrix, IRC, or GitHub Discussions (`endisneigh`, `ocdtrekkie`, `kirimita`). |
| WebAssembly/WASI portability vs. JRE and containers | ~3 comments | `devmunchies` and `dezzeus` contrasted Wasm/WASI's standards-based, language-agnostic bytecode portability with Java's JRE and heavier OS containers. |

## Implications for Collective

Locutus's early discussion clarifies how Collective occupies a complementary,
well-differentiated niche in the decentralized ecosystem
([project goals][readme]):

- **Aligns well with Collective's design decisions:**
  - *Purpose-built for durable archival and evolving datasets:* Where Locutus
    explicitly delegates long-term retention back to publishers, Collective is
    designed from day one to preserve and evolve shared collections durably
    across peer-donated capacity budgets, directly answering the link-rot and
    bulk-preservation need commenters raised ([ADR 0001][adr-0001],
    [ADR 0002][adr-0002], [ADR 0014][adr-0014]).
  - *Mutable living collections without unbounded append-only bloat:*
    Collective separates immutable commit objects (linking only data roots,
    with parent references in opaque payloads) from signed mutable collection
    heads, enabling history pruning and garbage collection of superseded
    editions without requiring an append-only global ledger
    ([ADR 0013][adr-0013]).
  - *Avoiding blockchain-style global immutability traps:* Because Collective
    keeps storage local-first and collection/community-scoped rather than a
    single global append-only chain, hosts retain explicit control over what
    collections they pin or drop ([ADR 0001][adr-0001], [ADR 0011][adr-0011],
    [ADR 0012][adr-0012]).
  - *Language-neutral stored formats instead of bespoke contract ABIs:*
    Collective defines standalone byte specs and test vectors for CIDs,
    envelopes, and codecs, matching developer interest in interoperable
    content-addressed base primitives ([ADR 0004][adr-0004],
    [ADR 0009][adr-0009]).
- **Risks and priorities this feedback reinforces:**
  - *Lead with concrete examples and clear mental models.* Developers quickly
    tune out high-level manifestos that omit sizing limits, data-model
    walkthroughs, and concrete CLI/API examples. Keeping user walkthroughs and
    crate docs crisp and concrete pays off immediately ([ADR 0011][adr-0011]).
  - *Stay precise about spam/abuse defenses.* Never describe anti-abuse or
    reputation mechanisms as making abuse "impossible"; frame defenses honestly
    in terms of cost, scope, and cohort safety ([ADR 0012][adr-0012]).
  - *Make decentralization disappear in routine workflows.* Adopt the
    developer-ergonomics lesson from `rklaehn` and `indigochill`: everyday
    workflows (browsing, staging edits, sharing links) should feel effortless
    even for users who care about resilience rather than ideology
    ([ADR 0011][adr-0011]).

[locutus-repo]: https://github.com/freenet/locutus
[hn-thread]: https://news.ycombinator.com/item?id=30979002
[freenet-1-0-summary]: ../2026-12-25-freenet-1-0/discussion.md
[readme]: ../../../README.md
[adr-0001]: ../../adrs/0001-decentralized-local-first-storage.md
[adr-0002]: ../../adrs/0002-immutable-content-addressed-merkle-dags.md
[adr-0004]: ../../adrs/0004-implementation-language-and-stored-formats.md
[adr-0009]: ../../adrs/0009-self-describing-cids-and-composable-codecs.md
[adr-0011]: ../../adrs/0011-user-walkthrough-and-day-1-day-2-workflows.md
[adr-0012]: ../../adrs/0012-threat-model-and-privacy-goals.md
[adr-0013]: ../../adrs/0013-commit-history-edition-chaining-and-mutable-heads.md
[adr-0014]: ../../adrs/0014-shards-as-unit-of-replication.md
