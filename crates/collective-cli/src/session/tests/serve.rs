//! A protocol client independent of `join`, against real foreground owners.

use std::io::{BufRead, BufReader};
use std::os::unix::fs::symlink;

use collective_fs::draft::snapshot::Snapshot;
use collective_host::{GetObjectRequest, OP_GET_OBJECT, OP_HAS_OBJECT};
use collective_http::wire::{REQUEST_PATH, encode_request_body};

use super::*;
use crate::control::Attachment;
use crate::import::{self, import_directory};

impl Running {
    fn answer(&mut self, line: &[u8]) {
        let mut input = self.0.as_mut().unwrap().stdin.take().unwrap();
        input.write_all(line).unwrap();
    }

    fn approve(&mut self) -> PublicLink {
        self.answer(b"y\n");
        // Read the link while the standalone server is still running.
        let child = self.0.as_mut().unwrap();
        let mut out = BufReader::new(child.stdout.take().unwrap());
        let (send, receive) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let mut preamble = String::new();
            while !preamble.ends_with("--command--\n") {
                assert_ne!(out.read_line(&mut preamble).unwrap(), 0);
            }
            let mut line = String::new();
            out.read_line(&mut line).unwrap();
            assert!(out.buffer().is_empty());
            send.send((out.into_inner(), line)).unwrap();
        });
        let (out, line) = receive.recv_timeout(WAIT).unwrap();
        child.stdout = Some(out);
        let link: PublicLink = line.strip_suffix('\n').unwrap().parse().unwrap();
        assert_eq!(line, format!("{link}\n"));
        assert_eq!(link.peer().ip(), Ipv4Addr::LOCALHOST);
        assert_ne!(link.peer().port(), 0);
        link
    }

    fn after_link(self, code: i32) {
        let (out, err) = self.collect(code);
        assert!(out.is_empty(), "{out}");
        assert!(
            err.contains("Serving ") && err.contains("No live updates"),
            "{err}"
        );
        assert!(!err.contains("collective://"));
    }
}

struct Peer(BufReader<TcpStream>);

impl Peer {
    fn connect(link: &PublicLink) -> Self {
        let stream = TcpStream::connect(link.peer()).unwrap();
        stream.set_read_timeout(Some(WAIT)).unwrap();
        Self(BufReader::new(stream))
    }

    fn post(&mut self, path: &str, body: &[u8], status: u16) -> Vec<u8> {
        let mut request = format!(
            "POST {path} HTTP/1.1\r\nHost: peer\r\nContent-Type: application/octet-stream\r\n\
             Content-Length: {}\r\n\r\n",
            body.len()
        )
        .into_bytes();
        request.extend_from_slice(body);
        self.0.get_mut().write_all(&request).unwrap();
        let mut line = String::new();
        self.0.read_line(&mut line).unwrap();
        assert!(line.starts_with(&format!("HTTP/1.1 {status} ")), "{line}");
        let mut length = None;
        loop {
            line.clear();
            assert_ne!(self.0.read_line(&mut line).unwrap(), 0);
            if line == "\r\n" {
                break;
            }
            if let Some(value) = line.strip_prefix("Content-Length: ") {
                length = Some(value.trim().parse().unwrap());
            }
        }
        let mut bytes = vec![0; length.unwrap()];
        self.0.read_exact(&mut bytes).unwrap();
        if status != 200 {
            assert!(bytes.is_empty());
        }
        bytes
    }

    fn get(&mut self, cid: &Cid, status: u16) -> Vec<u8> {
        let payload = GetObjectRequest::new(cid.clone()).encode();
        let body = encode_request_body(&OP_GET_OBJECT, &payload).unwrap();
        self.post(REQUEST_PATH, &body, status)
    }

    fn check_and_stall(link: &PublicLink, snapshot: &Snapshot) -> Self {
        assert_eq!(link.root(), snapshot.root().cid());
        let mut peer = Self::connect(link);
        for object in snapshot.objects().iter().rev() {
            assert_eq!(peer.get(object.cid(), 200), object.raw_bytes());
        }
        peer.0
            .get_mut()
            .write_all(b"POST /v1/request HTTP/1.1\r\n")
            .unwrap();
        peer
    }

    fn assert_closed(mut self, link: &PublicLink) {
        assert!(TcpStream::connect(link.peer()).is_err());
        match self.0.read(&mut [0]) {
            Ok(0) => {}
            Err(error) if error.kind() == io::ErrorKind::ConnectionReset => {}
            other => panic!("peer connection not closed: {other:?}"),
        }
    }
}

#[test]
fn only_the_confirmed_capture_is_readable_until_withdrawal_in_either_mode() {
    for attached in [false, true] {
        let dir = PrivateDir::new();
        let caller = dir.0.join("caller");
        let town = caller.join("town");
        fs::create_dir_all(town.join(".notes/empty")).unwrap();
        fs::write(town.join(".notes/.hidden"), b"secret-text").unwrap();
        fs::write(town.join("map.bin"), vec![0xff; 65_536]).unwrap();
        let original = import_directory(&town).unwrap();
        let host = attached.then(|| dir.spawn("host"));
        if attached {
            dir.wait_status("Foreground host");
        }
        let mut client = dir.spawn_in("serve ./town", &caller, false);
        let notice = client.notice(b"[y/N] ");
        for field in [
            "DRAFT PUBLIC",
            "Direct (loopback only; not anonymous)",
            town.to_str().unwrap(),
            ".notes/empty/",
            ".notes/.hidden",
            "map.bin",
            "65547 B",
            "Anyone on this machine could read it",
            "collective unserve",
        ] {
            assert!(notice.contains(field), "{notice}");
        }
        assert!(!notice.contains("secret-text") && !notice.contains("collective://"));
        assert_eq!(
            notice.contains("Closing this tab will NOT stop sharing"),
            attached
        );
        assert_eq!(notice.contains("foreground host exits"), attached);
        assert_eq!(notice.contains("this terminal closes"), !attached);
        assert!(dir.ok("status").contains("Serving: pending"));
        dir.conflict("serve town");

        fs::write(town.join("map.bin"), b"changed during confirmation").unwrap();
        let link = client.approve();
        assert_eq!(link.available_alias(&[]), "town");
        let standalone = if attached {
            client.after_link(0);
            None
        } else {
            assert!(!client.exited());
            Some(client)
        };
        fs::remove_file(town.join(".notes/.hidden")).unwrap();
        dir.conflict("serve town");
        let (status, err) = dir.spawn("status").collect(0);
        assert!(err.is_empty());
        for field in [
            "Serving: 1 snapshot",
            "Donated: 0 B",
            "Announcing: no",
            &link.root().to_text(),
            &link.peer().to_string(),
        ] {
            assert!(status.contains(field), "{status}");
        }
        let stalled = Peer::check_and_stall(&link, &original);
        let payload = GetObjectRequest::new(link.root().clone()).encode();
        let has = encode_request_body(&OP_HAS_OBJECT, &payload).unwrap();
        for (path, body) in [
            (REQUEST_PATH, has.as_ref()),
            (REQUEST_PATH, b"\x0dv1.object.putupload"),
            (REQUEST_PATH, b"\x0dv1.roots.list\x81"),
            ("/map.bin", b""),
            ("/control/stop", b""),
        ] {
            Peer::connect(&link).post(path, body, 403);
        }
        Peer::connect(&link).get(&Cid::from_draft_sha256(b"other"), 404);

        // Populate a real, distinct reader cache. It must survive withdrawal
        // but must not be offered by the next share.
        let mut reader = dir.spawn(&format!("join {link}"));
        let reader = if attached {
            reader.finish(0);
            None
        } else {
            assert!(reader.notice(b"reader> ").contains("root verified"));
            Some(reader)
        };
        let (map, _) = dir.spawn("open town/map.bin").finish_bytes(0);
        assert_eq!(map, vec![0xff; 65_536]);
        let withdrawn = dir.ok("unserve");
        stalled.assert_closed(&link);
        assert!(withdrawn.contains("Others may still have copies"));
        if let Some(owner) = standalone {
            owner.after_link(0);
        }
        let status = dir.ok("status");
        assert!(status.contains(ONE_READER) && status.contains("Peer listener: none"));
        assert!(status.contains(&format!("Joined town at {}", link.root())));
        assert!(!status.contains("Snapshot:") && !status.contains(&link.peer().to_string()));
        let (listed, notice) = dir.spawn("ls town").finish(0);
        assert_eq!(listed, ".notes/\nmap.bin\n");
        assert!(notice.contains("Local cache; 0 peer requests"), "{notice}");
        let (cached, log) = dir.spawn("open town/map.bin").finish_bytes(0);
        assert_eq!(cached, map);
        assert!(log.contains("Local cache; 0 peer requests"));

        let edited = import_directory(&town).unwrap();
        let mut next = dir.spawn_in("serve .", &town, false);
        assert!(!next.notice(b"[y/N] ").contains(".hidden"));
        let new_link = next.approve();
        assert_ne!(link.root(), new_link.root());
        let status = dir.ok("status");
        assert!(status.contains(&format!("Joined town at {}", link.root())));
        assert!(status.contains(&format!("Snapshot: town at {}", new_link.root())));
        let stalled = Peer::check_and_stall(&new_link, &edited);
        Peer::connect(&new_link).get(link.root(), 404);
        if let Some(host) = host {
            next.after_link(0);
            dir.ok("stop");
            let (out, log) = host.finish(0);
            assert!(out.is_empty());
            for event in [
                "Sharing confirmed",
                "Peer read",
                "Sharing withdrawn",
                "Sessions discarded: 2",
            ] {
                assert!(log.contains(event), "{log}");
            }
            for hidden in [
                "town",
                "map.bin",
                "secret-text",
                ".hidden",
                &link.root().to_text(),
            ] {
                assert!(!log.contains(hidden), "{log}");
            }
        } else {
            next.signal(Signal::INT);
            next.after_link(130);
            assert!(dir.ok("status").contains(ONE_READER));
            dir.ok("stop");
            reader.unwrap().finish(0);
        }
        stalled.assert_closed(&new_link);
        assert!(dir.ok("status").starts_with("Stopped."));
    }
}

#[test]
fn leaving_the_same_snapshot_keeps_the_confirmed_share_fetchable() {
    for attached in [false, true] {
        let dir = PrivateDir::new();
        let town = dir.0.join("town");
        fs::create_dir(&town).unwrap();
        fs::write(town.join("page"), b"1890\n").unwrap();
        let snapshot = import_directory(&town).unwrap();
        let total: usize = snapshot.objects().iter().map(|o| o.raw_bytes().len()).sum();
        let host = attached.then(|| dir.spawn("host"));
        if attached {
            dir.wait_status("Foreground host");
        }
        let idle = dir.ok("status");
        let mut publisher = dir.spawn("serve town");
        let link = publisher.approve();
        let standalone = if attached {
            publisher.after_link(0);
            None
        } else {
            Some(publisher)
        };
        let serving = dir.ok("status");
        assert!(serving.contains(NO_READERS) && serving.contains("Serving: 1 snapshot"));
        assert!(serving.contains(&format!("Snapshot: town at {}", link.root())));
        assert!(serving.contains(&link.peer().to_string()));
        assert!(serving.contains("0 B used /"));

        let mut client = dir.spawn(&format!("join {link}"));
        let reader = if attached {
            let (out, notice) = client.finish(0);
            assert!(out.is_empty());
            join::check_existing_share(&notice, true);
            None
        } else {
            join::check_existing_share(&client.prompt(), false);
            Some(client)
        };
        let cold = dir.ok("status");
        assert!(cold.contains(&format!("Joined town at {}", link.root())));
        assert!(cold.contains(&format!("Snapshot: town at {}", link.root())));
        assert!(cold.contains(if attached {
            "Foreground host"
        } else {
            "separate terminals"
        }));
        assert_eq!(dir.spawn("open town/page").finish(0).0, "1890\n");
        let warm = dir.ok("status");
        assert_ne!(cold, warm);
        assert!(warm.contains(&format!("{total} B used / {STORE_BYTES} B limit")));
        assert!(warm.contains("Offline copies: none | Donated: 0 B | Announcing: no"));
        if attached {
            assert!(
                dir.spawn(&format!("join {link}"))
                    .finish(0)
                    .1
                    .contains("Already joined town")
            );
        } else {
            dir.conflict(&format!("join {link}"));
        }
        assert!(dir.spawn("leave other").finish(1).1.contains("Not joined"));
        assert_eq!(dir.ok("status"), warm);

        let (left, err) = dir.spawn_with_policy("leave town", true).finish(0);
        assert!(
            err.is_empty() && left.contains("Left town.") && left.contains("Serving: 1 snapshot")
        );
        if let Some(reader) = reader {
            assert!(reader.finish(0).0.is_empty());
            let mut prompt = dir.spawn(&format!("join {link}"));
            prompt.prompt();
            prompt.answer(b"status\nleave town\n");
            let (output, notice) = prompt.finish(0);
            assert_eq!(output, cold);
            assert!(notice.contains("Left town."));
        }
        assert_eq!(dir.ok("status"), serving);
        for command in ["leave town", "open town/page"] {
            let (out, err) = dir.spawn(command).finish(1);
            assert!(out.is_empty() && err.contains("Not joined"));
        }
        assert_eq!(dir.ok("status"), serving);
        let peer = Peer::check_and_stall(&link, &snapshot);
        dir.ok("unserve");
        peer.assert_closed(&link);
        if let Some(owner) = standalone {
            owner.after_link(0);
        }
        assert_eq!(dir.ok("status"), idle);
        assert_eq!(fs::read(town.join("page")).unwrap(), b"1890\n");
        if let Some(host) = host {
            dir.ok("stop");
            let (_, log) = host.finish(0);
            assert!(log.contains("Reader left") && log.contains("Sessions discarded: 0"));
            assert!(!log.contains("town") && !log.contains(&link.root().to_text()));
        }
    }
}

#[test]
fn review_outlives_the_command_deadline_but_sharing_does_not_outlive_the_host() {
    let dir = PrivateDir::new();
    let source = dir.0.join("town.archive");
    fs::create_dir(&source).unwrap();
    let host = dir.spawn("host");
    dir.wait_status("Foreground host");
    let mut client = dir.spawn("serve town.archive");
    assert!(client.notice(b"[y/N] ").contains("Link name: snapshot"));
    std::thread::sleep(crate::control::DEADLINE);
    assert!(
        dir.ok("status")
            .contains("Peer listener: none | Serving: pending")
    );
    let link = client.approve();
    client.after_link(0);
    assert_eq!(link.available_alias(&[]), "snapshot");
    let stalled = Peer::check_and_stall(&link, &import_directory(&source).unwrap());
    host.signal(Signal::HUP);
    host.finish(130);
    stalled.assert_closed(&link);
    assert!(dir.ok("status").starts_with("Stopped."));
}

#[test]
fn decline_unsafe_input_and_tor_only_never_activate_a_share() {
    for attached in [false, true] {
        let dir = PrivateDir::new();
        let town = dir.0.join("town");
        fs::create_dir(&town).unwrap();
        let host = attached.then(|| dir.spawn("host"));
        if attached {
            dir.wait_status("Foreground host");
        }
        let idle = dir.ok("status");
        for response in [b"\n".as_slice(), b"n\n", b"", b"y no\n"] {
            let mut client = dir.spawn("serve town");
            client.notice(b"[y/N] ");
            client.answer(response);
            let (out, err) = client.finish(1);
            assert!(out.is_empty() && err.contains("Nothing shared"));
            assert_eq!(dir.ok("status"), idle);
        }
        let rejected = || {
            let (out, err) = dir.spawn("serve town").finish(1);
            assert!(out.is_empty() && err.contains("nothing shared") && !err.contains("[y/N]"));
            assert_eq!(dir.ok("status"), idle);
        };
        let bad = town.join(".outside");
        symlink("..", &bad).unwrap();
        rejected();
        fs::remove_file(&bad).unwrap();
        fs::File::create(&bad)
            .unwrap()
            .set_len(STORE_BYTES + 1)
            .unwrap();
        rejected();
        assert!(
            dir.spawn_with_policy("serve town", true)
                .finish(2)
                .1
                .contains("Tor-only")
        );
        assert_eq!(dir.ok("status"), idle);
        if let Some(host) = host {
            dir.ok("stop");
            assert!(!host.finish(0).1.contains("Sharing confirmed"));
        }
    }
    let dir = PrivateDir::new();
    let host = dir.spawn_with_policy("host", true);
    dir.wait_status("Foreground host");
    assert!(
        dir.spawn("serve not-for-display")
            .finish(2)
            .1
            .contains("Tor-only")
    );
    assert!(dir.ok("status").contains("Peer listener: none"));
    dir.ok("stop");
    host.finish(0);
}

#[tokio::test]
async fn mismatched_disconnected_or_withdrawn_offers_do_not_commit() {
    let dir = PrivateDir::new();
    let host = dir.spawn("host");
    dir.wait_status("Foreground host");
    let idle = dir.ok("status");
    let root = import::build(&import::Entries::new())
        .unwrap()
        .root()
        .cid()
        .clone();
    for commit in [false, true] {
        let reservation = Attachment::connect(&dir.0.join("a/host"))
            .await
            .unwrap()
            .reserve()
            .await
            .unwrap()
            .unwrap();
        let mut entries = import::Entries::new();
        if commit {
            entries.insert("extra".into(), Some(vec![1]));
        }
        let prepared = reservation.transfer("town", &root, entries).await.unwrap();
        assert!(dir.ok("status").contains("Serving: pending"));
        if commit {
            assert_eq!(prepared.commit().await.unwrap(), Err(Rejection::Failed));
        } else {
            drop(prepared);
        }
        dir.wait_status(&idle);
    }
    fs::create_dir(dir.0.join("town")).unwrap();
    let mut pending = dir.spawn("serve town");
    pending.notice(b"[y/N] ");
    dir.ok("unserve");
    unknown(pending);
    assert_eq!(dir.ok("status"), idle);
    dir.ok("stop");
    assert!(!host.finish(0).1.contains("Sharing confirmed"));
}
