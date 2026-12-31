# Freenet 1.0 Hacker News feedback summary

Summary of the Hacker News discussion on the
[Freenet 1.0 announcement][freenet-1-0] ([HN item 51052051][hn-thread],
summarized in [article.md](./article.md); posted December 25, 2026; 1,334
points and 487 fetched comments across 82 top-level threads, with active
participation from Freenet founder Ian Clarke, posting as `sanity`).

## Context

The announced "Freenet 1.0" is a Rust and WebAssembly rewrite (formerly
codenamed Locutus) designed as a programmable distributed hash table (DHT) for
serverless, real-time applications with shared mutable state. Unlike the
original 1999 Java Freenet — renamed [Hyphanet][hyphanet] in 2023 — this
version does **not** provide built-in anonymity, instead leaving anonymity to
optional application-layer services.

Because Collective shares adjacent territory (decentralized, peer-to-peer
storage where participants contribute local disk and bandwidth), this thread
offers a comprehensive snapshot of what technical early adopters want, fear,
and reject in decentralized systems.

## What people want

- **A concrete, everyday reason to exist beyond ideology.** Commenters
  repeatedly asked what a decentralized network gives them that the existing
  web does not. The strongest positive motivations were practical: escaping
  surveillance capitalism, ads, CAPTCHAs, and algorithmic feeds; reclaiming
  true social networks within chosen circles rather than algorithmic social
  media ("Facebook without Facebook"); and keeping public archives (such as
  Anna's Archive) resilient against corporate or state takedowns. One
  commenter specifically lamented that Freenet lacks persistent storage,
  calling persistence what would make such a system genuinely useful.
- **Portable ownership of data, identity, and social graphs.** Several users
  defined online freedom around three concrete controls: who you interact
  with, what happens to your data, and the ability to move your data and
  connections without depending on a single platform or DNS registrar.
  Systems like AT Proto (portable personal repositories and "plausible exit")
  and Nostr (simple cryptographic keypairs and signed posts) were praised on
  this axis.
- **Explicit host control over stored and served content.** Commenters drew a
  sharp line between sharing a protocol and donating hardware — and between
  publishing read-only data versus granting remote peers write access to
  local storage: *"I'm OK with sharing a protocol with objectionable
  material… I'm not OK with providing compute and storage for it."* Several
  wanted friend-nets / trusted communities, mandatory end-to-end encryption
  (E2EE) so helpers cannot stumble into plaintext abuse, or explicit opt-in
  selection over what their node hosts.
- **Clear, honest privacy and threat-model boundaries.** Users asked projects
  to distinguish clearly between privacy (E2EE), consumer anonymity, publisher
  anonymity, pseudonymous reputation, and censorship resistance — and to
  state what the system protects against up front rather than burying caveats
  in an FAQ.
- **Reliable availability without "roll-of-the-dice" P2P fragility.** Skeptics
  of pure peer-to-peer models worried about BitTorrent-style missing data
  when peers go offline and real-world NAT/CGNAT barriers. Combining ordinary
  peers with always-on community nodes or relays was widely seen as more
  realistic.
- **Safe, transparent installation and clean removal.** Commenters asked for
  native OS packages (`dnf`, etc.) and unprivileged containers (Docker and
  rootless Podman) prominently featured as primary install options, plus
  reliable service stop/uninstall behavior that leaves nothing running
  behind.
- **Simple, layered, language-neutral architecture.** Experienced
  distributed-systems engineers favored loosely coupled, interchangeable
  layers over monolithic "replace the whole web" stacks. Developers welcomed
  WebAssembly but asked for standard cross-language interfaces (such as the
  Wasm Component Model / WIT) rather than bespoke Rust-only ABIs.
- **User-controlled filtering and topic-scoped community reputation.**
  Nostalgia for early Usenet and forums — alongside modern high-barrier
  communities such as Matrix and Reticulum — highlighted concrete features
  still missing from mainstream platforms: client-side kill files, filtering,
  opt-in curated attestation lists, room-level moderation, and anonymous
  cryptographic identities that earn topic-scoped reputation distinct from
  raw popularity so communities can filter spam and AI bots without a single
  global censor.
- **Plain-English explanations and cross-device access.** Readers asked for
  accessible "ELI5" explanations alongside technical whitepapers, and some
  criticized desktop-only assumptions that treat mobile devices as an
  afterthought.

## What people do not want

- **Legal or moral liability for unknowingly hosting illegal material.** This
  was the single most cited dealbreaker for running a node. Commenters across
  many independent threads refused to donate disk, bandwidth, or compute — or
  allow remote writes to local disk — if doing so risks hosting CSAM or
  darknet markets, attracting police raids or cross-border extradition
  exposure, or getting their residential IP throttled or banned like a Tor
  exit node.
- **Accidental exposure to CSAM and "cohort stigma."** Multiple commenters
  recounted opening classic Freenet, encountering CSAM within minutes, and
  permanently abandoning the ecosystem. Others noted a selection-bias risk:
  if an alternative network is disproportionately associated with fringe
  actors, simply running it looks suspicious to ISPs, employers, or courts.
- **Weak or "bolted-on" anonymity marketed under an anonymity brand.** Critics
  argued that anonymity is fragile and hard to layer on top without leaking
  network metadata, and objected to launching under the Freenet name without
  built-in anonymity.
- **Intrusive installation and stubborn background services.** Commenters
  strongly pushed back on `curl ... | sh` as the headline install path and
  called out an uninstaller bug that left root-owned symlinks and a daemon
  still serving peers after uninstalling and closing the desktop app.
- **Visible AI-generated prose, UI, and unreviewed "vibe-coded" security
  code.** A vocal set of commenters dismissed the whitepaper and website as
  obviously LLM-written ("Claudish" / "slop"), and late comments explicitly
  distrusted security and networking claims in a codebase perceived as heavily
  AI-generated without clear human auditability. Recommending a proprietary
  commercial AI tool in a "free web" manual also drew criticism as an
  ideological mismatch.
- **Unilateral governance and confusing rebrands.** Reusing the "Freenet"
  name for a different protocol while renaming the older volunteer-maintained
  network to Hyphanet sparked recurring hostility and practical complaints
  that web search and LLM lookups are now muddled across two incompatible
  systems.
- **Unjustified complexity, flaky demos, and dated UI.** Commenters pushed
  back on grand "web replacement" claims without clear resource economics
  (free-riding concerns), broken directory links, mobile browser errors
  (Firefox on iOS), and "dorky 90s" aesthetics.
- **Unfiltered anonymous spaces drowned by AI bots.** Many felt open
  anonymous forums are no longer viable because LLM bot farms can flood
  channels into "decoherence," drown out local consensus, or build deceptive
  synthetic audiences while platform PII and stylometry erode real privacy.

## Key conversations

| Conversation | Share of thread | Core tension and takeaways |
| --- | --- | --- |
| Anonymity, free speech, and CSAM | ~150+ comments (`#18`, `#1`, `#5`) | Whether a decentralized network without strong built-in anonymity has a distinct value proposition; whether CSAM is an inevitable side effect ("anonymity canary") or a solvable moderation/curation problem; read-only publishing vs. remote write access to local disk; and separating privacy, anonymity, and censorship resistance. |
| AI bots, synthetic audiences, stylometry, and reputation | ~110 comments (`#18`) | Even with network anonymity, LLM spam can drown out human speech ("an open mic for robots" and informational "decoherence"), while automated stylometry threatens to de-anonymize authors. Commenters contrasted algorithmic social media with trusted-circle social networks and pointed to anonymous cryptographic identities with earned topic-scoped trust (noting the hard problem of separating trust from popularity). |
| Naming, forking, and governance | ~75 comments (`#1`, `#6`, `#9`, `#28`, `#48`) | Heated debate between Ian Clarke and critics over renaming Locutus to Freenet and moving the legacy codebase to Hyphanet. Even sympathetic observers felt the rename created avoidable drama and permanently muddled searchability. |
| AI-authored code, docs, and security trust | ~35 comments (`#0`, `#12`, `#22`, `#47`, `#81`) | Split between pragmatists ("I only care if the software works") and skeptical early adopters who treat AI-written whitepapers ("Claudish") and perceived "vibe-coded" security-sensitive code as severe negative trust signals. |
| Onboarding, packaging, mobile, and early-web nostalgia | ~30 comments (`#3`, `#15`, `#20`, `#27`, `#43`, `#65`) | Concrete UX complaints (`curl \| sh`, leftover daemon/root symlinks after uninstall, iOS Firefox errors, desktop-only focus) alongside longing for Usenet/forum tooling (kill files, threading, ad-free communities) and mentions of high-barrier communities like Matrix and Reticulum. |
| Architecture comparisons and layering | ~25 comments (`#8`, `#11`, `#21`, `#32`, `#33`, `#39`, `#80`, `#18`) | Comparisons with AT Proto, Nostr, Reticulum, IPFS/Dat, Yggdrasil, and HORNET/Tor (noting HORNET remains largely a 2015 paper without large testnets). Recurring calls for layered designs, realistic NAT/CGNAT relay or always-on peer strategies, persistent storage, and standard Wasm Component Model bindings. |
| Host liability, ISP risk, extradition, and free-riding | ~20 comments (`#7`, `#16`, `#24`, `#31`, `#34`, `#41`, `#72`, `#73`, `#78`) | Practical fear of legal exposure and cross-border extradition for hosting unknown third-party content, residential IP bans or ISP throttling, DDoS risk, cohort stigma, and how a non-token P2P network sustains resource contribution without collapsing to free-riding. |

## Implications for Collective

Collective is a local-first, peer-to-peer storage system for preserving and
evolving shared datasets ([project goals][readme]) rather than a general
serverless web runtime. Several parts of Collective's planned architecture
already align with what commenters asked for, while other threads highlight
adoption risks to watch closely as implementation progresses:

- **Aligns well with Collective's design decisions (not yet all implemented):**
  - *Concrete purpose and persistent storage:* Focusing on durable, versioned,
    offline-first collections (libraries, archives, shared datasets) answers
    the "why does this exist?" and missing-persistence critiques directly
    ([ADR 0001][adr-0001], [ADR 0002][adr-0002], [ADR 0013][adr-0013]).
  - *Explicit storage consent and community boundaries:* Starting in safe
    reader mode (`0 B` donated) with explicit consent ([ADR 0011][adr-0011]),
    supporting Private Community pools alongside Public Commons
    ([ADR 0012][adr-0012]), and replicating verifiable shards of chosen
    collections ([ADR 0014][adr-0014]) directly addresses host-liability fears,
    reluctance to grant arbitrary remote disk writes, and the preference for
    trusted communities over an undifferentiated global blob store.
  - *Honest, layered threat model:* Explicitly distinguishing plaintext public
    archives, capability-encrypted datasets, at-rest storage blinding, and
    optional bridged Tor — while stating out-of-scope adversaries plainly —
    avoids the confusion around "is this anonymous or not?"
    ([ADR 0010][adr-0010], [ADR 0012][adr-0012]).
  - *Layered, language-neutral stored formats:* Governing wire and storage
    bytes with standalone specs and test vectors keeps the storage and
    transport layers decoupled and independently implementable
    ([ADR 0004][adr-0004], [ADR 0006][adr-0006], [ADR 0009][adr-0009]).
- **Risks and priorities this feedback reinforces:**
  - *Keep storage donation scoped to collections or communities users choose.*
    Even with blind, encrypted objects ([ADR 0003][adr-0003]), many users will
    not donate disk space to arbitrary strangers' unknown data. Preserving
    specific archives or communities a participant cares about is a far
    stronger trust and incentive model than blind global hosting.
  - *Ship trustworthy packaging and spotless lifecycle controls.* When
    `collective` user-facing builds land, lead with native package managers
    and unprivileged containers (Docker / rootless Podman) rather than
    `curl | sh`, and test that stopping or uninstalling leaves zero stray
    daemons or root-owned artifacts.
  - *Explain availability and NAT realities clearly.* Document how always-on
    community anchor hosts complement intermittent member laptops behind
    NAT/CGNAT so newcomers do not dismiss Collective as unreliable pure P2P.
  - *Invest in clear, human-edited public docs and verifiable engineering
    rigor.* Technical evaluators are highly sensitive to AI-styled ("Claudish")
    prose and distrust opaque "vibe-coded" security implementations. Keep
    public announcements, quickstarts, and specs concise, visibly
    human-crafted, and backed by transparent test vectors and deterministic
    verification ([ADR 0004][adr-0004], [ADR 0005][adr-0005],
    [ADR 0008][adr-0008]).

[freenet-1-0]: https://freenet.org/about/news/freenet-1-0/
[hn-thread]: https://news.ycombinator.com/item?id=51052051
[hyphanet]: https://www.hyphanet.org/
[readme]: ../../../README.md
[adr-0001]: ../../adrs/0001-decentralized-local-first-storage.md
[adr-0002]: ../../adrs/0002-immutable-content-addressed-merkle-dags.md
[adr-0003]: ../../adrs/0003-storage-objects-and-application-entities.md
[adr-0004]: ../../adrs/0004-implementation-language-and-stored-formats.md
[adr-0005]: ../../adrs/0005-deterministic-simulated-network.md
[adr-0006]: ../../adrs/0006-transport-independent-service-interfaces.md
[adr-0008]: ../../adrs/0008-scorecard-for-evaluating-changes.md
[adr-0009]: ../../adrs/0009-self-describing-cids-and-composable-codecs.md
[adr-0010]: ../../adrs/0010-read-access-control-key-distribution-and-revocation.md
[adr-0011]: ../../adrs/0011-user-walkthrough-and-day-1-day-2-workflows.md
[adr-0012]: ../../adrs/0012-threat-model-and-privacy-goals.md
[adr-0013]: ../../adrs/0013-commit-history-edition-chaining-and-mutable-heads.md
[adr-0014]: ../../adrs/0014-shards-as-unit-of-replication.md
