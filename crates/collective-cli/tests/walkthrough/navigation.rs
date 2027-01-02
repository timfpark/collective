//! Assertions at the two independent loopback routes and the installed terminals.
//! Export only checked fixture identities and counts, not links or terminal text.

use serde_json::{Value, json};

use super::*;

pub(super) struct Navigation {
    pub trial: Trial,
    pub town: peer::Observer,
    pub music: peer::Observer,
    notices: peer::Observer,
    pub attached: bool,
}

impl Navigation {
    pub fn new(attached: bool) -> Self {
        Self {
            trial: Trial::navigation(),
            town: peer::Observer::bind(),
            music: peer::Observer::bind(),
            notices: peer::Observer::bind(),
            attached,
        }
    }

    fn calls(&self) -> [usize; 3] {
        [
            self.town.take_requests(),
            self.music.take_requests(),
            self.notices.take_requests(),
        ]
    }

    pub fn check(&self, town: usize, music: usize, result: impl Into<Value>) {
        self.trial
            .checkpoint(self.calls(), [town, music, 0], result.into());
    }

    pub fn local(&self, result: impl Into<Value>) {
        self.check(0, 0, result);
    }

    pub fn confirmed(&self, name: &str, share: &Share) {
        let file = if name == "notices" {
            "hours.txt"
        } else {
            "page-07.txt"
        };
        let target = self.trial.target(&format!("{name}/{file}"));
        assert_eq!(share.root.to_text(), target.root);
        self.local(json!({"confirmed": name, "root": share.root.to_text()}));
    }

    pub fn joined(&self, name: &str, root: &Cid, notice: &str) {
        let (prefix, lifetime, owner, prompt) = if self.attached {
            (
                "collective ",
                format!(
                    "Foreground host keeps this reader until 'collective leave {name}' or host exit."
                ),
                "the same foreground host",
                "",
            )
        } else {
            (
                "",
                format!("Standalone reader. To close it: 'leave {name}'. More: 'help'."),
                "'collective share' in another terminal",
                ROOT_PROMPT,
            )
        };
        assert_eq!(
            notice,
            format!(
                "Joined {name} at {root} (root verified).\nTry: {prefix}open {name}/page-07.txt\n\
                 {lifetime}\n{DIRECT} | Donated: 0 B\n\
                 Separate confirmed share for anyone on this machine. It may differ; check '{prefix}status'.\n\
                 Share owner: {owner}. Leaving does not withdraw it.\n\
                 Ends on owner exit or 'collective unshare' in a shell.\n{prompt}"
            )
        );
        self.check(
            usize::from(name == "town"),
            usize::from(name == "music"),
            json!({"joined": name, "root": root.to_text()}),
        );
    }

    pub fn status(&self, status: &str, town: Option<&Cid>, music: &Cid, notices: &Share) -> Value {
        let (reader, owner) = if self.attached {
            ("Foreground host", "host")
        } else {
            (
                "Standalone reader and share (separate terminals)",
                "first share terminal",
            )
        };
        let count = if town.is_some() { 2 } else { 1 };
        let town_line = town.map_or_else(String::new, |root| {
            format!("Joined town at {root} (root verified).\n")
        });
        let alias = if town.is_some() { "<alias>" } else { "music" };
        assert_eq!(
            status,
            format!(
                "Owner: {reader} | Readers: {count} joined\n\
                 Joined music at {music} (root verified).\n{town_line}\n\
                 Serving: 1 snapshot until 'collective unshare' or the {owner} exits.\n\
                 Snapshot: notices at {}\nPeer listener: 1 (anyone on this machine)\n\n\
                 {DIRECT} | Donated: 0 B\n\
                 Evictable RAM cache, never served | Offline copies: none | Announcing: no\n\
                 Close one reader: collective leave {alias} | End all: collective stop\n",
                notices.root
            )
        );
        json!({
            "readers": count, "share": "notices", "root": notices.root.to_text(),
            "owner": owner, "audience": "anyone on this machine", "listeners": 1,
            "donated_bytes": 0, "offline_copies": 0, "announcing": false
        })
    }

    pub fn open<T>(
        &self,
        account: &mut Account<'_>,
        prompt: Option<&mut Running>,
        path: &str,
        root: &Cid,
        calls: [usize; 2],
        forward: impl FnOnce() -> T,
    ) -> T {
        let (out, receipt, suffix, reply) = if let Some(reader) = prompt {
            account.enter(reader, &format!("open {path}"));
            let reply = forward();
            let (out, receipt) = reader.prompt();
            (out, receipt, ROOT_PROMPT, reply)
        } else {
            let read = account.run(&["open", path]);
            let reply = forward();
            let (out, receipt) = read.finish();
            (out.into_bytes(), receipt, "", reply)
        };
        let mode = if self.attached {
            "Attached to host"
        } else {
            "Standalone reader"
        };
        let source = if calls == [0, 0] { CACHE } else { DIRECT };
        assert_eq!(
            receipt,
            format!(
                "VERIFIED {path} against {root} ({} B)\n{source} | {mode}\n{suffix}",
                out.len()
            )
        );
        self.check(calls[0], calls[1], self.trial.page(path, root, &out));
        reply
    }

    pub fn read_notices(&self, visitor: &mut Account<'_>, notices: &Share) {
        let link = visitor.copy_link(&self.notices.named_link("notices", &notices.root));
        let path = visitor.copy_path("hours.txt");
        let reader = visitor.run(&["open", &link, &path]);
        let directory = self.notices.forward(notices.address, &notices.root);
        self.notices
            .forward(notices.address, &child(&notices.root, &directory, &path));
        let (out, receipt) = reader.finish();
        assert_eq!(
            receipt,
            format!(
                "VERIFIED hours.txt against {} (5 B)\n{DIRECT} | Standalone, one read\n",
                notices.root
            )
        );
        self.trial.checkpoint(
            self.calls(),
            [0, 0, 2],
            self.trial
                .page("notices/hours.txt", &notices.root, out.as_bytes()),
        );
    }

    pub fn check_log(&self, log: &str) {
        assert_eq!(self.calls(), [0; 3]);
        assert_eq!(log.matches("Peer read:").count(), 2);
        for hidden in [
            "1890",
            "Band",
            "Waltz",
            "corrupt-not-for-display",
            "page-07.txt",
        ] {
            assert!(!log.contains(hidden), "{log}");
        }
    }
}
