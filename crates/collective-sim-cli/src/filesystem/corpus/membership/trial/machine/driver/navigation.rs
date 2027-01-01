//! Point timings are taken by the owner before framing. Everything else
//! includes the caller's complete checked control exchange.

use std::time::Instant;

use collective_fs::draft::link::safe_alias;
use collective_object::Cid;
use sha2::{Digest, Sha256};

use super::super::operations::ALIAS_PAGE;
use super::{Arm, Driver, Error, Json, Member, Step, check, elapsed, object, operations};

pub(in crate::filesystem::corpus::membership::trial::machine) fn logarithmic(
    n: u32,
    comparisons: u64,
) -> bool {
    if n == 0 {
        return comparisons == 0;
    }
    let ceiling = u64::from(u32::BITS - (n - 1).leading_zeros() + 1);
    (1..=ceiling).contains(&comparisons)
}

impl Driver<'_> {
    pub(in super::super) fn lookup(
        &mut self,
        verb: &str,
        target: &str,
        expected: Option<&Cid>,
        metric: Option<String>,
    ) -> Result<(), Error> {
        let reply = self.account.reader.request(&format!("{verb} {target}"))?;
        let (time, result) = reply.split_once(' ').ok_or("missing lookup time")?;
        let (work, actual) = result.split_once(' ').ok_or("missing lookup counters")?;
        let name = if verb == "alias" { target } else { "town" };
        let answer = expected.map_or_else(|| "-".into(), |cid| format!("{name} {cid}"));
        check(actual == answer, "incorrect point lookup")?;
        if self.case.arm == Arm::Catalog {
            let comparisons = work.parse::<u64>()?;
            check(
                logarithmic(self.joined, comparisons),
                "missing or non-logarithmic lookup work",
            )?;
            if let Some(label) = &metric {
                self.sample.comparisons.insert(label.clone(), comparisons);
            }
        } else {
            check(work == "-", "unexpected control lookup counters")?;
        }
        if let Some(label) = metric {
            self.sample.time(&label, time.parse()?)?;
        }
        Ok(())
    }

    pub(in super::super) fn points(
        &mut self,
        state: &str,
        town: Option<&Member>,
    ) -> Result<(), Error> {
        for verb in ["alias", "root"] {
            if verb == "root" && self.case.arm == Arm::Eight {
                continue;
            }
            let miss = if verb == "alias" {
                "Town".into()
            } else {
                self.case.work.notices.root.to_text()
            };
            self.lookup(verb, &miss, None, Some(format!("{verb}_miss_{state}")))?;
            if let Some(m) = town {
                let target = if verb == "alias" {
                    m.alias.clone()
                } else {
                    m.root.to_text()
                };
                self.lookup(
                    verb,
                    &target,
                    Some(&m.root),
                    Some(format!("{verb}_hit_{state}")),
                )?;
            }
        }
        self.peers.quiet()
    }

    pub(in super::super) fn detail(&mut self, m: &Member, stalled: bool) -> Result<(), Error> {
        if self.case.arm == Arm::Eight {
            return Ok(());
        }
        let start = Instant::now();
        let answer = self
            .account
            .reader
            .request(&format!("detail {}", m.alias))?;
        let expected = format!(
            "{} {} 1 true {} {}",
            m.alias,
            m.root,
            m.inline[&m.root].len(),
            usize::from(stalled)
        );
        check(answer == expected, "incorrect detail or stalled read count")?;
        self.sample.time(
            if stalled { "detail_stalled" } else { "detail" },
            elapsed(start),
        )
    }

    pub(super) fn list(&mut self, step: &Step) -> Result<(), Error> {
        let fault = step.action == "interrupt_after_first_page";
        let prefix = if fault { "" } else { &step.target };
        let timed = self.phase == "catalog" && !fault && prefix.is_empty();
        let mut client = self.account.reader.begin(&format!("aliases {prefix}"))?;
        let mut sha = Sha256::new();
        let mut count = 0_u64;
        let mut last = String::new();
        let mut text = String::new();
        let mut first = None;
        let deadline = client.start + std::time::Duration::from_secs(30);
        loop {
            check(Instant::now() < deadline, "enumeration deadline")?;
            let frame = client.frame()?;
            let paged = self.case.arm == Arm::Catalog;
            if paged && frame == "end" {
                client.end()?;
                break;
            }
            let lines = frame
                .strip_prefix(if paged { "page " } else { "complete " })
                .ok_or("incomplete alias stream")?;
            let n = lines.lines().count();
            check(
                (!paged || n > 0) && n <= ALIAS_PAGE && (lines.is_empty() || lines.ends_with('\n')),
                "invalid alias page",
            )?;
            for name in lines.lines() {
                check(
                    safe_alias(name) && name.starts_with(prefix) && name > last.as_str(),
                    "invalid alias order",
                )?;
                name.clone_into(&mut last);
                count += 1;
            }
            sha.update(lines);
            if step.output.as_str().is_some() {
                check(count <= 2, "oversized walkthrough listing")?;
                text.push_str(lines);
            }
            if !paged {
                client.end()?;
                break;
            }
            if count == ALIAS_PAGE as u64 {
                first = Some(elapsed(client.start));
            }
            if fault {
                check(count == ALIAS_PAGE as u64, "short interrupted first page")?;
                match step.target.as_str() {
                    "slow_client" => client.end()?,
                    "disconnect" => break,
                    "revision_change" => {
                        check(
                            self.account.reader.request("rename town temporary")? == "renamed",
                            "rename during enumeration",
                        )?;
                        client.send("next")?;
                        check(client.frame()? == "incomplete", "spliced listing revisions")?;
                        client.end()?;
                        check(
                            self.account.reader.request("rename temporary town")? == "renamed",
                            "restore alias after change",
                        )?;
                    }
                    _ => return Err("unexpected interruption".into()),
                }
                break;
            }
            client.send("next")?;
        }
        let output = if step.output.as_str().is_some() {
            Json::string(text)
        } else {
            object([
                ("names", Json::uint(count)),
                ("sha256", Json::string(format!("{:x}", sha.finalize()))),
            ])
        };
        check(
            output == step.output,
            "incorrect aliases or incomplete prefix",
        )?;
        if timed {
            let full = elapsed(client.start);
            self.sample.time("all_aliases", full)?;
            if self.case.arm == Arm::Catalog {
                check(
                    count < ALIAS_PAGE as u64 || first.is_some(),
                    "missing first page",
                )?;
                self.sample.time("first_128", first.unwrap_or(full))?;
            }
        }
        Ok(())
    }

    pub(in super::super) fn stalled_control(&mut self, town: &Member) -> Result<(), Error> {
        self.sample
            .time("status_stalled", self.account.status(self.joined)?)?;
        self.detail(town, true)?;
        if self.case.arm == Arm::Catalog {
            let mut names = self.case.work.population.aliases().take(ALIAS_PAGE);
            let mut client = self.account.reader.begin("aliases")?;
            let frame = client.frame()?;
            let page = frame.strip_prefix("page ").ok_or("missing first page")?;
            check(
                page.ends_with('\n') && page.lines().eq(names.by_ref()),
                "incorrect stalled first page",
            )?;
            if self.joined < ALIAS_PAGE as u32 {
                client.send("next")?;
                check(client.frame()? == "end", "missing end marker")?;
                client.end()?;
            }
            self.sample
                .time("first_128_stalled", elapsed(client.start))?;
        }
        self.peers.quiet()
    }

    pub(in super::super) fn first_read(&mut self, town: &Member) -> Result<(), Error> {
        self.cold()?;
        self.points("cold", Some(town))?;
        self.phase = "first_read";
        for (name, calls) in [
            ("open_cold", vec![town.root.clone(), town.page.clone()]),
            ("open_warm", Vec::new()),
        ] {
            let step = operations::page(town, &calls);
            let ns = self.dispatch(&step)?;
            self.sample.time(name, ns)?;
            self.record(&step);
            self.peers.quiet()?;
        }
        self.points("warm", Some(town))
    }
}
