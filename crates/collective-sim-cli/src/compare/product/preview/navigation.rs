//! The two-source oracle is independent of the process driver. These are
//! expected observations, never arguments to execute from a manifest or report.

use std::collections::BTreeMap;

use super::{
    Error, Json, OWNER, Steps, TWO, TWO_MANIFEST, TWO_STEPS, Task, VISITOR, action_cost, object,
    require_array, require_field, require_object, require_str, require_u64, sha256_hex,
};

pub(super) const TASKS: &[Task] = &[
    Task {
        metric: "navigation_steps",
        test: "two_collections_foreground_host",
        window: "Install, start a host, confirm notices, compare two joins, leave town and check both survivors",
        actor: VISITOR,
        steps: Steps::Two {
            host: true,
            recovery: false,
        },
        verified: 6,
    },
    Task {
        metric: "navigation_steps",
        test: "two_collections_standalone_prompt",
        window: "Install, confirm notices, navigate at reader>, leave the current reader and check both survivors",
        actor: VISITOR,
        steps: Steps::Two {
            host: false,
            recovery: false,
        },
        verified: 7,
    },
    Task {
        metric: "navigation_recovery_steps",
        test: "two_collections_foreground_host_recovery",
        window: "Host visit including owner loss, restart, failed join, corruption, source loss and repeated reads",
        actor: VISITOR,
        steps: Steps::Two {
            host: true,
            recovery: true,
        },
        verified: 8,
    },
    Task {
        metric: "navigation_recovery_steps",
        test: "two_collections_standalone_prompt_recovery",
        window: "Prompt visit including owner loss, restart, failed join, corruption, source loss and external leave",
        actor: VISITOR,
        steps: Steps::Two {
            host: false,
            recovery: true,
        },
        verified: 10,
    },
];

struct Page {
    root: Json,
    receipt: Json,
}

fn targets() -> Result<[Page; 4], Error> {
    let manifest = Json::parse(str::from_utf8(TWO_MANIFEST)?)?;
    let doc = require_object(&manifest, TWO)?;
    let task = require_object(require_field(doc, "task", TWO)?, TWO)?;
    if require_str(doc, "id", TWO)? != "two-collections"
        || require_u64(doc, "schema_version", TWO)? != 1
        || require_u64(doc, "task_version", TWO)? != 1
        || require_str(doc, "rubric", TWO)? != "adr-0008-v1"
        || require_str(task, "scope", TWO)? != "real_machine"
        || require_field(task, "steps", TWO)?
            != &Json::Array(TWO_STEPS.iter().copied().map(Json::string).collect())
    {
        return Err("incompatible navigation task or rubric".into());
    }
    let page = |target: &Json, path: &str| -> Result<Page, Error> {
        let fields = require_object(target, TWO)?;
        if require_str(fields, "path", TWO)? != path {
            return Err("unexpected navigation target".into());
        }
        let root = Json::string(require_str(fields, "root", TWO)?);
        let bytes = require_array(require_field(fields, "stdout_bytes", TWO)?, TWO)?
            .iter()
            .map(|n| {
                n.as_u64()
                    .and_then(|n| u8::try_from(n).ok())
                    .ok_or("invalid fixture byte")
            })
            .collect::<Result<Vec<_>, _>>()?;
        let receipt = object([
            ("verified", Json::string(path)),
            ("root", root.clone()),
            ("bytes", Json::uint(bytes.len() as u64)),
            ("stdout_sha256", Json::string(sha256_hex(&bytes))),
        ]);
        Ok(Page { root, receipt })
    };
    let [town, music, band, notices] = require_array(require_field(task, "targets", TWO)?, TWO)?
    else {
        return Err("expected four navigation targets".into());
    };
    Ok([
        page(town, "town/page-07.txt")?,
        page(music, "music/page-07.txt")?,
        page(band, "town/music/page-07.txt")?,
        page(notices, "notices/hours.txt")?,
    ])
}

struct Schedule {
    step: &'static str,
    commands: Vec<Json>,
}

impl Schedule {
    fn add(&mut self, actor: &str, line: &str, check: Option<([u64; 3], Json)>) {
        let calls = check.as_ref().map(|(calls, _)| calls.iter().sum());
        let check = check.map_or(Json::Null, |([town, music, notices], result)| {
            object([
                ("town", Json::uint(town)),
                ("music", Json::uint(music)),
                ("notices", Json::uint(notices)),
                ("result", result),
            ])
        });
        self.commands.push(object([
            ("actor", Json::string(actor)),
            (
                "argv",
                Json::Array(line.split_ascii_whitespace().map(Json::string).collect()),
            ),
            ("step", Json::string(self.step)),
            ("peer_requests", Json::opt_uint(calls)),
            ("check", check),
        ]));
    }

    fn reader(&mut self, line: &str, town: u64, music: u64, result: Json) {
        self.add(VISITOR, line, Some(([town, music, 0], result)));
    }

    fn local(&mut self, line: &str, result: &str) {
        self.reader(line, 0, 0, Json::string(result));
    }

    fn recovery(&mut self, line: &str, reason: &str) {
        self.reader(line, 0, 0, object([("recovery", Json::string(reason))]));
    }

    fn notices(&mut self, page: &Page) {
        self.add(OWNER, "copy public_link", None);
        self.add(OWNER, "copy page_path", None);
        self.add(
            OWNER,
            "collective open @notices_link hours.txt",
            Some(([0, 0, 2], page.receipt.clone())),
        );
    }
}

pub(super) fn commands(host: bool, recovery: bool) -> Result<Json, Error> {
    let [town, music, band, notices] = targets()?;
    let binding =
        |kind, name, page: &Page| object([(kind, Json::string(name)), ("root", page.root.clone())]);
    let status = |readers| {
        object([
            ("readers", Json::uint(readers)),
            ("share", Json::string("notices")),
            ("root", notices.root.clone()),
            (
                "owner",
                Json::string(if host { "host" } else { "first share terminal" }),
            ),
            ("audience", Json::string("anyone on this machine")),
            ("listeners", Json::uint(1)),
            ("donated_bytes", Json::uint(0)),
            ("offline_copies", Json::uint(0)),
            ("announcing", Json::Bool(false)),
        ])
    };
    let failure = |reason, exit| {
        object([
            ("failure", Json::string(reason)),
            ("exit", Json::uint(exit)),
        ])
    };
    let failed_read = |reason, exit| {
        object([
            ("failure", Json::string(reason)),
            ("exit", Json::uint(exit)),
            ("root", town.root.clone()),
        ])
    };
    let mut s = Schedule {
        step: "setup",
        commands: vec![],
    };
    for (name, page) in [("town", &town), ("music", &music)] {
        s.add(OWNER, "install collective", None);
        s.add(OWNER, &format!("collective share {name}"), None);
        s.add(
            OWNER,
            "share y",
            Some(([0; 3], binding("confirmed", name, page))),
        );
    }
    s.add(VISITOR, "install collective", None);
    let prefix = if host { "collective " } else { "" };
    for interrupt in [true, false] {
        if interrupt && !recovery {
            continue;
        }
        s.step = "setup";
        if host {
            s.add(VISITOR, "collective host", None);
            s.local("collective status --verbose", "idle");
        }
        s.local("collective ls", "empty");
        s.add(VISITOR, "collective share notices", None);
        s.reader("share y", 0, 0, binding("confirmed", "notices", &notices));
        s.step = "join-town";
        s.add(VISITOR, "copy public_link", None);
        s.reader(
            "collective join @town_link",
            1,
            0,
            binding("joined", "town", &town),
        );
        s.step = "join-music";
        s.add(VISITOR, "copy public_link", None);
        s.reader(
            &format!("{prefix}join @music_link"),
            0,
            1,
            binding("joined", "music", &music),
        );
        s.local("collective ls", "both_aliases");
        s.reader("collective status", 0, 0, status(2));
        s.local("collective help", "shell_help");
        if !host {
            s.local("ls", "both_aliases");
            s.reader("status", 0, 0, status(2));
            s.local("help", "root_help");
        }
        if interrupt {
            s.step = "owner-loss";
            s.reader(
                "collective open music/page-07.txt",
                0,
                1,
                failure("owner_lost", 1),
            );
            if !host {
                s.notices(&notices);
                s.local("collective stop", "stopped");
            }
            s.recovery("collective status --verbose", "owner_lost");
        }
    }
    if recovery {
        s.step = "failed-join";
        s.local("collective status --verbose", "roots_only");
        s.add(VISITOR, "copy public_link", None);
        s.reader(
            &format!("{prefix}join @extra_link"),
            0,
            1,
            failure("invalid_directory", 7),
        );
        s.recovery("collective status --verbose", "invalid_directory");
        s.local("collective ls", "both_aliases");
    }
    let town_read = format!("{prefix}open town/page-07.txt");
    let music_read = format!("{prefix}open music/page-07.txt");
    s.step = "open-town";
    s.reader(&town_read, 1, 0, town.receipt.clone());
    s.step = "open-music";
    s.reader(&music_read, 0, 1, music.receipt.clone());
    s.step = "find-band";
    s.reader(
        &format!("{prefix}open town/music/page-07.txt"),
        2,
        0,
        band.receipt.clone(),
    );
    s.reader(
        "collective ls town/archive",
        1,
        0,
        Json::string("notes_listed"),
    );
    if recovery {
        s.step = "outage";
        let notes = "collective open town/archive/notes.txt";
        s.reader(notes, 3, 0, failed_read("integrity", 6));
        s.add(
            OWNER,
            "collective stop",
            Some(([0; 3], Json::string("town_stopped"))),
        );
        s.reader(notes, 1, 0, failed_read("unavailable", 4));
        s.reader("collective status --verbose", 0, 0, status(2));
        s.recovery("collective ls", "unavailable");
        s.step = "open-town";
        s.reader(&town_read, 0, 0, town.receipt);
        s.step = "open-music";
        s.reader(&music_read, 0, 0, music.receipt.clone());
        s.step = "find-band";
    }
    let absent = failed_read("wrong_root", 3);
    if host {
        s.reader(
            "collective open town/archive/music/page-07.txt",
            0,
            0,
            absent,
        );
        s.recovery("collective ls", "wrong_root");
        s.reader("collective open town/music/page-07.txt", 0, 0, band.receipt);
    } else {
        s.local("cd town/archive", "in_archive");
        s.local("help", "relative_help");
        s.reader(&music_read, 0, 0, absent);
        s.recovery("cd /", "wrong_root");
        s.local("cd town", "in_town");
        s.reader(&music_read, 0, 0, band.receipt);
    }
    s.step = "leave-town";
    s.local(
        if host || recovery {
            "collective leave town"
        } else {
            "leave"
        },
        "left_town",
    );
    s.step = "check-music";
    s.reader(
        "collective open town/page-07.txt",
        0,
        0,
        failure("not_joined", 1),
    );
    s.recovery("collective ls", "not_joined");
    if !host {
        s.reader(&music_read, 0, 0, music.receipt.clone());
    }
    s.reader("collective open music/page-07.txt", 0, 0, music.receipt);
    s.step = "check-notices";
    s.reader("collective status --verbose", 0, 0, status(1));
    s.notices(&notices);
    Ok(Json::Array(s.commands))
}

/// Recount the captured prefix even when the next assertion or teardown failed.
pub(super) fn summary(commands: &Json) -> Result<Json, Error> {
    let mut by_step = BTreeMap::new();
    let mut failures = Vec::new();
    let mut recoveries = Vec::new();
    let mut wrong_root = Vec::new();
    for (i, command) in require_array(commands, TWO)?.iter().enumerate() {
        let fields = require_object(command, TWO)?;
        let step = require_str(fields, "step", TWO)?;
        let counts = by_step.entry(step.to_owned()).or_insert([0_u64; 2]);
        let actor = match require_str(fields, "actor", TWO)? {
            VISITOR => 0,
            OWNER => 1,
            _ => return Err("invalid navigation actor".into()),
        };
        counts[actor] += action_cost(require_array(require_field(fields, "argv", TWO)?, TWO)?);
        let result = require_field(fields, "check", TWO)?
            .as_object()
            .and_then(|check| check.get("result"))
            .and_then(Json::as_object);
        let Some(result) = result else { continue };
        let position = Json::uint((i + 1) as u64);
        if let Some(failure) = result.get("failure") {
            if matches!(failure.as_str(), Some("wrong_root" | "not_joined")) {
                wrong_root.push(position.clone());
            }
            failures.push(position);
        } else if result.contains_key("recovery") {
            recoveries.push(position);
        }
    }
    let counts = by_step.into_iter().map(|(id, [visitor, owner])| {
        (
            id,
            object([
                ("newcomer_actions", Json::uint(visitor)),
                ("owner_actions", Json::uint(owner)),
            ]),
        )
    });
    Ok(object([
        ("rubric", Json::string("adr-0008-v1")),
        ("by_step", Json::Object(counts.collect())),
        ("failure_steps", Json::Array(failures)),
        ("recovery_steps", Json::Array(recoveries)),
        ("wrong_root_attempts", Json::uint(wrong_root.len() as u64)),
        ("wrong_root_steps", Json::Array(wrong_root)),
        ("human_comprehension", Json::Null),
    ]))
}
