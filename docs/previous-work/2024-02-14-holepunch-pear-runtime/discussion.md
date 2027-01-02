# Holepunch Pear Runtime Hacker News feedback summary

Summary of the Hacker News discussion on the
[Holepunch Pear Runtime launch announcement][article-source] (see
[article summary](./article.md); [HN item 39373960][hn-thread], posted
February 14, 2024; 92 points and 47 fetched comments across 11 top-level
threads, with a brief reply from Holepunch CEO Mathias Buus Madsen, posting as
`mafintosh`).

## Context

Holepunch (the Tether-backed company behind Hypercore and Keet) announced Pear
Runtime as an open-source JavaScript peer-to-peer application platform
promising "zero server infrastructure costs, ever." Because the linked launch
post was a press release with almost no technical detail, commenters spent much
of the thread piecing together what the platform actually does, probing mobile
P2P networking realities, and debating Tether's sponsorship.

## Positive reception and what people want

- **Real-world proof that P2P works under censorship.** One user
  (`humbleferret`) reported regularly using Holepunch's flagship app, Keet, for
  video calls with friends in regions with censored Internet, praising its
  voice and video quality as surpassing mainstream alternatives.
- **Frictionless P2P app development and distribution.** Commenters welcomed
  efforts to lower the barrier to building decentralized apps, noting that
  pairing a P2P stack with a local client-as-server JavaScript runtime felt
  novel (`peter_d_sherman`) and recalling earlier visions like Firestr
  (`mempko`) where friends could share and collaboratively edit encrypted P2P
  graphical apps with no central user tracking.
- **Clear technical architecture up front.** Engineers wanted a concise
  architectural overview explaining the exact building blocks (replicated log,
  DHT, UDP holepunching, transport over UDP, encrypted routing) and how Pear
  compares to `libp2p`, WebRTC/PeerJS, or browser-based P2P libraries like
  `trystero`.
- **Browser reach or clear justification for native runtimes.** Web P2P
  developers (`dmotz`, `jmakov`) emphasized how effortless web distribution is
  and asked whether Hyperswarm would support browsers or why a downloadable
  runtime was chosen over Rust+Wasm (another commenter cited WebRTC ISP
  blocking and web performance).
- **Accessible onboarding and key-exchange UX.** Reflecting on past P2P tools,
  commenters stressed that public-key identity management and exchanging long
  key strings remain intimidating obstacles to mainstream adoption, and that
  device-bound desktop-only identities severely limit real-world reach.
- **Practical mobile P2P support and documentation.** Readers immediately asked
  whether mobile platforms are supported — and when `mafintosh` replied
  "Already supported :)", they followed up asking for actual documentation.

## Critiques, concerns, and skepticism

- **Heavy pushback against marketing hype and missing technical depth.**
  Multiple commenters dismissed the announcement as "ad speak" and "dreadful
  marketing drivel" (`araes`, `silasdavis`, `oohffyvfg`), noting that even the
  linked documentation lacked a high-level technical overview.
- **Skepticism of "zero server infrastructure costs, ever."** Commenters
  immediately challenged the claim (`seu`: *"Aha. Who pays for it?"*) and
  questioned what bootstrap or signaling servers are still required to make
  holepunching work in practice (`silasdavis`; countered by `synctext` citing
  phone-to-phone CGNAT holepunching research in [arXiv:2311.04658][cgnat-paper]
  and Tribler).
- **Severe mobile P2P engineering barriers.** Networking practitioners argued
  that mobile P2P is notoriously hard not only because of symmetric and
  carrier-grade NATs, but even more because of:
  - *Battery drain (`api`):* Keeping P2P links alive through NAT or IPv6
    stateful-firewall timeouts requires continuous keepalive packets that
    prevent cellular radios and basebands from sleeping.
  - *Roaming and bootstrap churn (`chatmasta`):* Moving between cell towers
    breaks slow P2P bootstrapping (e.g., ~30 seconds for Tor) and forces the
    network to repeatedly re-learn peer locations.
  - *Immovable middleboxes (`api` vs. `zrm`):* Carriers and enterprise firewall
    admins have little incentive to enable Port Control Protocol (RFC 6887),
    forcing developers to treat middleboxes as "natural laws" or adopt
    duty-cycled wake/gossip/sleep schedules (`__MatrixMan__`).
- **Tether backing, crypto stigma, and single-vendor risk.** Tether's financial
  backing triggered a major sub-thread. Beyond debating Tether's reserve
  controversies, commenters raised two durable open-source concerns:
  - *Ecosystem bus factor (`rockooooo`):* Open-source projects whose developers
    all work for one sponsor often wither if that sponsor fails before an
    independent community forms.
  - *Reputational heuristic (`oohffyvfg`, `actionfromafar`):* Association with
    controversial crypto entities acts as a negative signal for busy engineers
    evaluating whether a stack will make sound, non-gimmicky engineering
    choices.
- **Data-structure complexity beyond connectivity.** Even supportive readers
  (`Uptrenda`, `diggan`) observed that NAT traversal is only half the battle:
  meaningful P2P apps also need difficult replicated data structures (CRDTs or
  equivalent), making small ephemeral groups much easier than general durable
  apps.

## Key conversations

| Conversation | Share of thread | Core tension and takeaways |
| --- | --- | --- |
| Mobile P2P: battery, CGNAT, roaming, and middleboxes (`#39375181`) | ~11 comments | Deep dive into why mobile P2P is hard: keepalive radio battery drain even on IPv6 (`api`), cell-tower roaming breaking bootstrap (`chatmasta`), carrier refusal to deploy RFC 6887 (`zrm` vs. `api`), and duty-cycled gossip (`__MatrixMan__`). `mafintosh` stated mobile is already supported, prompting requests for docs. |
| Tether sponsorship and single-company OSS risk (`#39375527`) | ~11 comments | Debate over Tether/USDT reserve controversies alongside pragmatic open-source concerns: single-sponsor bus factor if funding vanishes (`rockooooo`) and crypto-association skepticism (`oohffyvfg`, `actionfromafar`). |
| Marketing hype, missing architecture, and "zero server cost" (`#39376986`, `#39379298`, `#39380421`, `#39381152`) | ~7 comments | Strong criticism of press-release prose without a technical overview; `silasdavis` reverse-engineered the 5-part stack from module docs; `seu` questioned who pays for "zero server costs"; `synctext` pointed to phone-to-phone CGNAT holepunching research ([arXiv:2311.04658][cgnat-paper]). |
| Browser vs. native runtime and IPv6/NAT primer (`#39376549`, `#39381066`, `#39379299`) | ~10 comments | `dmotz` (`trystero`) lamented missing Hyperswarm browser support; `jmakov` asked why not Rust+Wasm in the browser; `justahuman74`, `pooper`, `petergrace`, and `p1mrx` clarified why IPv6 improves addressability yet still faces stateful firewalls and non-portable ISP prefixes. |
| Keet field report and historical P2P lessons (`#39375831`, `#39377100`) | ~8 comments | `humbleferret` praised Keet's call quality under Internet censorship; `mempko` shared lessons from building Firestr (2013), highlighting key-exchange UX friction and the reach penalty of desktop-only, device-bound identities. |

## Implications for Collective

The Pear Runtime discussion underscores practical adoption and networking
lessons directly relevant to Collective ([project goals][readme]):

- **Lead with technical clarity and plain-spoken claims, never hype.**
  Press-release language ("groundbreaking", "zero server costs forever")
  alienated Hacker News engineers immediately and invited scrutiny of every
  missing detail. Collective's ADR-driven documentation and explicit
  trade-off accounting — including stating out-of-scope adversaries and real
  availability constraints ([ADR 0012][adr-0012]) — earn far higher trust.
- **Treat NATs, firewalls, roaming, and intermittent peers as core design
  constraints.** Mobile and residential networks impose stateful firewalls,
  CGNAT, roaming topology churn, and battery constraints. Collective's choice
  to simulate real direct/Tor link profiles and peer churn deterministically
  ([ADR 0005][adr-0005], [ADR 0008][adr-0008]) and avoid assuming continuous
  always-connected keepalives fits periodic, offline-first synchronization
  ([ADR 0001][adr-0001]) far better than always-hot P2P messaging assumptions.
- **Solve key-exchange and onboarding UX explicitly.** Echoing the Firestr
  retrospective, raw cryptographic strings intimidate users. Collective's
  single-link sharing, zero-secret envelopes, and file grants/bundles
  ([ADR 0010][adr-0010], [ADR 0011][adr-0011]) directly target this friction
  while preserving multi-device portability rather than device-bound identity.
- **Avoid single-vendor runtime lock-in.** Commenters worried about both
  single-company bus factor and closed-ecosystem runtime assumptions. Defining
  Collective's wire and storage formats as language-independent byte
  specifications with test vectors ([ADR 0004][adr-0004],
  [ADR 0006][adr-0006], [ADR 0009][adr-0009]) ensures datasets remain readable
  and implementable independent of any single organization or runtime.

[article-source]: https://pears.com/blog/holepunch-unveils-groundbreaking-open-source-peer-to-peer-app-development-platform-pear-runtime
[hn-thread]: https://news.ycombinator.com/item?id=39373960
[cgnat-paper]: https://arxiv.org/abs/2311.04658
[readme]: ../../../README.md
[adr-0001]: ../../adrs/0001-decentralized-local-first-storage.md
[adr-0004]: ../../adrs/0004-implementation-language-and-stored-formats.md
[adr-0005]: ../../adrs/0005-deterministic-simulated-network.md
[adr-0006]: ../../adrs/0006-transport-independent-service-interfaces.md
[adr-0008]: ../../adrs/0008-scorecard-for-evaluating-changes.md
[adr-0009]: ../../adrs/0009-self-describing-cids-and-composable-codecs.md
[adr-0010]: ../../adrs/0010-read-access-control-key-distribution-and-revocation.md
[adr-0011]: ../../adrs/0011-user-walkthrough-and-day-1-day-2-workflows.md
[adr-0012]: ../../adrs/0012-threat-model-and-privacy-goals.md
