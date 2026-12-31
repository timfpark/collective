# Veilid Hacker News feedback summary

Summary of the Hacker News discussion on the post-DEF CON launch of
[Veilid][veilid-home] (summarized in [article.md](./article.md);
[HN item 37118124][hn-thread], posted August 14, 2023 by `homarp`; 180 points
and 71 fetched comments across 19 top-level threads, with active participation
from Veilid contributor `kstrauser`).

## Context

Fresh off its DEF CON 31 debut by Cult of the Dead Cow members, Veilid
introduced an open-source, Rust-based, mobile-first P2P application framework
blending ideas from Tor, IPFS, BitTorrent, and Secure Scuttlebutt — notably
without any blockchain or token. While commenters welcomed a serious,
non-crypto privacy effort, experienced distributed-systems and security
engineers quickly probed its hardest unsolved edges: Sybil/DoS resilience,
host legal liability, CGNAT traversal, browser P2P support, and launch
readiness.

## What people want

- **Non-blockchain, non-AI privacy infrastructure.** Multiple commenters
  (`nateb2022`, `gmerc`, `fieldbob`) celebrated seeing a modern P2P privacy
  project built without cryptocurrency tokens or hype, and `kstrauser`
  explicitly confirmed Veilid rejected blockchain architectures (such as NKN).
- **Real-world mobile and CGNAT resilience.** Commenters (`ugjka`, `bartvk`)
  probed how P2P apps survive carrier-grade NAT, hostile mobile ISPs, and
  battery constraints. Readers appreciated `kstrauser`'s concrete definition of
  "mobile-first" (handling flaky/switching connections, CGNAT hole punching via
  known peers, and low battery draw rather than turning phones into "hand
  warmers").
- **Accessible cross-language and browser local-first APIs.** Developers
  (`ngc6677`, `brunoqc`, `pthatcherg`) asked for easy JavaScript/JSON client
  access for offline-capable browser apps and full peer-to-peer web-client
  participation (e.g., via ICE+DTLS+SCTP or ICE+QUIC), welcoming `kstrauser`'s
  confirmation of Veilid's JSON API and intent to make web clients equal P2P
  peers.
- **Pragmatic serialization and bindings that drive adoption.** When `cryo`
  questioned binding Veilid to Rust and Cap'n Proto instead of a W3C-style
  binary spec, several engineers (`nextaccountic`, `summm`, `doctorpangloss`)
  defended Cap'n Proto as mature, multi-implementation, and far easier to wrap
  across languages than GNUnet's little-adopted custom binary specifications.
- **Unconditional protocol neutrality.** In a governance debate (`some_random`,
  `kstrauser`), readers valued a clear commitment that privacy infrastructure
  must remain structurally neutral — unable to selectively censor users —
  rather than adding central backdoors to exclude unpopular groups.
- **Measured network benchmarks and modern cryptography.** Engineers asked for
  real throughput/latency metrics (`generalizations`), ephemeral post-quantum
  key exchange on P2P links (`nullc`), and core forward secrecy (`reedriley`).

## What people do not want

- **Open DHTs without credible Sybil and DoS/tarpit defenses.** The most
  detailed technical critiques (`api`, `nullc`, `3np`) warned that pure P2P
  DHTs are notoriously vulnerable to well-resourced botnets or nation states
  running "sleeper" Sybil nodes that toggle between normal behavior and
  error-maximizing tarpits. Because privacy makes identifying bad nodes harder,
  critics argued that skipping tokenization still leaves an unsolved open
  problem ("the Internet is a war zone").
- **Ignoring strict host liability and planted-illegal-content attacks.**
  Veteran protocol engineer `nullc` emphasized that any anonymous distributed
  storage system must explicitly address strict legal liability for unlawful
  material — including adversaries intentionally inserting illegal data to
  defame operators and force a network shutdown — and noted the lack of a
  Freenet comparison.
- **Broken or login-gated launch links.** Commenters (`dTal`, `dboreham`,
  `soitgoes511`) expressed immediate frustration when the advertised VeilidChat
  proof-of-concept repo redirected to a GitLab signup wall, calling it a poor
  first impression for privacy-conscious evaluators.
- **Implementation lock-in disguised as a protocol.** Skeptics (`cryo`) worried
  that treating one Rust codebase and Cap'n Proto schema as "the thing itself"
  discourages independent implementations and long-term standardization.
- **Crypto hijacking risks if tokens are ever introduced.** Even when one
  commenter (`miav`) floated quietly adopting PoW/PoS Sybil defenses without
  crypto branding, `3np` countered that third parties inevitably wrap and
  pump-and-dump any transferable token unless the economics are explicitly
  hardened against it.
- **Discord-only community channels and hosting friction.** Some users found
  relying solely on Discord strange for a privacy project (`NayamAmarshe`,
  citing Matrix as a better interim choice), while others debated whether
  hosting on GitLab limits contributor discovery (`say_it_as_it_is`, countered
  with Wireshark, QEMU, Inkscape, and F-Droid by `prmoustache`).

## Key conversations

| Conversation | Share of thread | Core tension and takeaways |
| --- | --- | --- |
| Sybil attacks, DoS resilience, Web of Trust, and tokenization | ~15 comments | `api` and `nullc` argued that open P2P DHTs face brutal sleeper-bot Sybil and tarpit DoS attacks from nation states or botnets; `Aerbil313` defended recursive Web-of-Trust bubbles (I2P/Freenet); `miav` and `3np` debated whether PoW/PoS economic costs can ever avoid crypto pump-and-dump hijacking. |
| Governance neutrality and "unsavory actors" | ~9 comments | `some_random` questioned whether cDc would preserve privacy guarantees once extremists or criminals adopt Veilid; `kstrauser` argued that genuine privacy structurally prevents central censorship ("you can't know what other people are saying unless they want you to"). |
| Launch readiness, private VeilidChat repo, and GitLab hosting | ~10 comments | Frustration over the login-gated `veilidchat` GitLab link (`dTal`, `dboreham`) vs. `kstrauser` explaining DEF CON schedule crunch; side thread debating whether GitLab isolates open-source projects compared to GitHub (`say_it_as_it_is`, `prmoustache`). |
| Mobile-first engineering, CGNAT traversal, and browser P2P | ~12 comments | Clarified "mobile-first" means surviving CGNAT, flaky radios, and battery limits (`kstrauser`), hole punching via known peers (`weld`, Syncthing `#8423`), JSON API for JS clients (`ngc6677`, `brunoqc`), and WebRTC/ICE+QUIC for browser P2P (`pthatcherg`). |
| Cap'n Proto RPC vs. independent binary standards | ~4 comments | `cryo` wanted a W3C-style standard independent of Rust/Cap'n Proto; `nextaccountic`, `summm`, and `doctorpangloss` argued pragmatic IDL bindings beat GNUnet's low-adoption binary specs. |
| Host liability, Freenet comparison, PQ crypto, and forward secrecy | ~3 comments | `nullc` raised strict liability for planted illegal files, DHT DoS mitigations vs. Freenet, and missing ephemeral post-quantum P2P crypto; `reedriley` asked about protocol-level forward secrecy; `generalizations` asked for network throughput metrics. |

## Implications for Collective

Veilid's reception reinforces why Collective pairs a non-blockchain Rust design
with formal wire specs, realistic threat modeling, and quantitative simulation
([project goals][readme]):

- **Aligns well with Collective's design decisions:**
  - *No blockchain, plus explicit Sybil/abuse and host-liability modeling:*
    Collective shares Veilid's rejection of tokens, but directly confronts the
    exact critiques `api` and `nullc` raised: scoping storage donation to
    explicitly chosen collections and Private Community pools (avoiding blind
    global hosting of arbitrary stranger files), applying at-rest storage
    blinding, and designing cohort-safe abuse defenses ([ADR 0011][adr-0011],
    [ADR 0012][adr-0012]).
  - *Bridged Tor over an unvetted custom anonymity mesh:* Rather than inventing
    and defending a novel anonymous routing layer from scratch, Collective
    keeps transport pluggable and pairs direct TCP with isolated, bridged Tor
    for optional network privacy ([ADR 0006][adr-0006], [ADR 0012][adr-0012]).
  - *Independent byte specs alongside Rust ergonomics:* Collective gets Rust's
    safety and native performance while answering `cryo`'s standardization
    concern by governing stored and wire formats through standalone specs and
    test vectors under `spec/` ([ADR 0004][adr-0004], [ADR 0009][adr-0009]).
  - *Empirical performance before public claims:* Collective's deterministic
    discrete-event simulator and eight-dimension scorecard measure throughput,
    latency, availability, and Tor overhead systematically rather than guessing
    at scale behavior ([ADR 0005][adr-0005], [ADR 0008][adr-0008]).
- **Risks and priorities this feedback reinforces:**
  - *Model adversarial Sybil/tarpit and planted-content scenarios explicitly.*
    As Collective's Public Commons and peer-discovery protocols evolve, test
    tarpit peers, degraded links, and adversarial churn inside deterministic
    simulation scenarios and document what adversaries remain out of scope
    ([ADR 0005][adr-0005], [ADR 0012][adr-0012]).
  - *Plan for NAT/CGNAT and intermittent mobile/laptop peers.* Clearly design
    and explain how always-on anchor hosts, relays, and NAT traversal work so
    users behind carrier-grade NAT can participate reliably.
  - *Track post-quantum and forward-secrecy roadmap choices cleanly.* Thanks
    to self-describing CIDs and composable payload codecs
    ([ADR 0009][adr-0009]), Collective can upgrade hash and encryption suites
    cleanly without breaking offline historical decoding — document that
    upgrade path explicitly.
  - *Never launch with broken or gated demo links.* Ensure public releases,
    repositories, and runnable examples work out of the box on day one.

[veilid-home]: https://veilid.com/
[hn-thread]: https://news.ycombinator.com/item?id=37118124
[readme]: ../../../README.md
[adr-0004]: ../../adrs/0004-implementation-language-and-stored-formats.md
[adr-0005]: ../../adrs/0005-deterministic-simulated-network.md
[adr-0006]: ../../adrs/0006-transport-independent-service-interfaces.md
[adr-0008]: ../../adrs/0008-scorecard-for-evaluating-changes.md
[adr-0009]: ../../adrs/0009-self-describing-cids-and-composable-codecs.md
[adr-0011]: ../../adrs/0011-user-walkthrough-and-day-1-day-2-workflows.md
[adr-0012]: ../../adrs/0012-threat-model-and-privacy-goals.md
