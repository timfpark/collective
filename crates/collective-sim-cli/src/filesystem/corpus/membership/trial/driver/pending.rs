//! Start both reads before waiting for either last reply. This keeps the
//! catalog's real one-second fetch deadlines, including across simulated Tor.

use collective_runtime::{TaskHandle, TaskJoinError};

use super::*;

pub(in super::super) const SLOW_MS: u64 = 100;

enum Completion {
    Join(Receipt),
    Read(Verified),
}

pub(super) struct Pending {
    task: TaskHandle<Result<Completion, Fault>>,
    packet: Held,
    started: u64,
    state: &'static str,
    relative: String,
}

impl Driver {
    pub(super) async fn start_pending(&mut self, group: &[Step]) -> Result<(), Error> {
        let mut waiting = Vec::new();
        for step in group {
            let binding = member(step)?;
            let (route, receive) = self
                .net
                .reader
                .delayed(step.requests.last().ok_or("no reply to delay")?);
            let owner = self.account.owner.clone();
            let started = self.net.now();
            let tasks = self.net.reader.ctx.tasks();
            let (task, relative) = if step.action == "delay_join" {
                let hint = link(binding)?;
                check(hint.name() == step.target, "wrong admission hint")?;
                (
                    tasks.spawn(
                        async move { owner.join(&route, &hint).await.map(Completion::Join) },
                    )?,
                    String::new(),
                )
            } else {
                let target = step.target.clone();
                let (alias, relative) = path(&step.target)?;
                check(alias == binding.alias, "wrong delayed alias")?;
                (
                    tasks.spawn(async move {
                        let (alias, file) = target.split_once('/').ok_or(Fault::InvalidPath)?;
                        owner
                            .read(&route, alias, Request::Open(file))
                            .await
                            .map(Completion::Read)
                    })?,
                    relative.to_owned(),
                )
            };
            waiting.push((
                binding,
                receive,
                task,
                relative,
                started,
                self.page_state(step),
            ));
        }
        for (binding, mut receive, task, relative, started, state) in waiting {
            let packet = receive
                .recv()
                .await
                .ok_or("read ended before the requested stall")?;
            if !relative.is_empty() {
                check(
                    self.account.owner.evict(&binding.root) == Err(Fault::Busy)
                        && self.account.owner.cached(&binding.root),
                    "in-use root was evictable",
                )?;
            }
            check(!task.is_finished(), "pending task already completed")?;
            let job = Pending {
                task,
                packet,
                started,
                state,
                relative,
            };
            check(
                self.pending.insert(binding.alias.clone(), job).is_none(),
                "duplicate pending task",
            )?;
        }
        Ok(())
    }

    pub(super) async fn finish_pending(&mut self, step: &Step) -> Result<Answer, Error> {
        let alias = &step.target;
        let binding = member(step)?;
        let owner = &self.account.owner;
        if step.action == "release_late_reply" {
            let (reply, page, old) = self.late.take().ok_or("no cancelled reply")?;
            let before = owner.usage();
            check(
                owner
                    .identity(alias)
                    .is_some_and(|(root, generation)| root != binding.root && generation > old)
                    && binding.page == page,
                "missing alias reuse before late delivery",
            )?;
            reply.release(true)?;
            check(
                !owner.cached(&page) && before == owner.usage(),
                "late delivery changed cache",
            )?;
            self.account.check_names()?;
            return Ok(empty("discarded"));
        }

        let pending = self.pending.remove(alias);
        if step.action == "release_join" {
            let job = pending.ok_or("missing verifier")?;
            job.packet.release(false)?;
            let Ok(Completion::Join(receipt)) = job.task.await? else {
                return Err("delayed verification failed".into());
            };
            return self.admission(step, Ok(receipt));
        }

        let (root, generation) = self
            .account
            .names
            .get(alias)
            .ok_or("missing active reader")?;
        check(*root == binding.root, "pending operation redirected")?;
        let generation = *generation;
        if pending.is_some() && alias == "town" {
            self.net
                .reader
                .clock()
                .sleep(DurationNs::from_millis(SLOW_MS))
                .await;
        }
        let start = self.net.now();
        if step.action == "leave" {
            owner
                .leave(alias)
                .await
                .map_err(|e| format!("leave: {e:?}"))?;
            check(
                owner.identity(alias).is_none(),
                "departed generation still visible",
            )?;
            self.account.names.remove(alias);
            if pending.is_none() {
                self.sample.drain_ns.push(self.net.now() - start);
                return Ok(empty("left"));
            }
        }
        let job = pending.ok_or("missing delayed read")?;
        let held = self.net.now() - job.packet.since_ns;
        let answer = match step.action {
            "release_open" => {
                job.packet.release(false)?;
                let Ok(Completion::Read(verified)) = job.task.await? else {
                    return Err("stalled reader made no progress".into());
                };
                self.seen.insert(binding.page.clone());
                self.result(step, &job.relative, Ok(verified))?
            }
            "leave" => {
                check(
                    matches!(job.task.await?, Err(Fault::Cancelled)) && self.late.is_none(),
                    "leave did not cancel and drain the selected read",
                )?;
                self.late = Some((job.packet, binding.page.clone(), generation));
                self.sample.drain_ns.push(self.net.now() - start);
                empty("cancelled_and_drained")
            }
            "cancel_open" => {
                job.task.abort();
                check(
                    matches!(job.task.await, Err(TaskJoinError::Cancelled)),
                    "interrupted read completed",
                )?;
                job.packet.release(true)?;
                check(!owner.cached(&binding.page), "cancelled page cached")?;
                self.sample.drain_ns.push(self.net.now() - start);
                empty("cancelled")
            }
            _ => return Err("unsupported release".into()),
        };
        self.sample.attempts.push(Attempt {
            reader: alias.clone(),
            generation: Some(generation),
            state: job.state,
            outcome: answer.0,
            elapsed: self.net.now() - job.started,
            held,
            cancel_to_drain: (step.action != "release_open").then(|| self.net.now() - start),
        });
        Ok(answer)
    }
}
