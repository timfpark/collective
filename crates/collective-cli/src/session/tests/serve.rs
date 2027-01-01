//! A protocol client independent of `join`, against real foreground owners.

use std::io::{BufRead, BufReader};
use std::os::unix::fs::symlink;

use collective_fs::draft::snapshot::Snapshot;
use collective_host::{GetObjectRequest, OP_GET_OBJECT, OP_HAS_OBJECT};
use collective_http::wire::{REQUEST_PATH, encode_request_body};

use super::*;
use crate::control::Attachment;
use crate::import::{self, import_directory};

impl PrivateDir {
    pub(super) fn reviewing(&self) -> Running {
        fs::create_dir_all(self.0.join("fixture")).unwrap();
        let mut client = self.spawn("serve fixture");
        client.notice(b"[y/N] ");
        client
    }

    pub(super) fn share(&self) -> (Running, PublicLink) {
        let mut client = self.reviewing();
        let link = client.approve();
        (client, link)
    }

    pub(super) fn start_listener(&self) -> (SocketAddr, TcpStream) {
        let (client, link) = self.share();
        client.after_link(0);
        let mut peer = Peer::connect(&link);
        let raw = peer.get(link.root(), 200);
        assert_eq!(Cid::from_draft_sha256(&raw), *link.root());
        (link.peer(), peer.0.into_inner())
    }

    fn expect_link(&self, command: &str, expected: &PublicLink) {
        let (out, err) = self.spawn(command).finish_bytes(0);
        assert_eq!(out, format!("{expected}\n").as_bytes());
        assert!(err.is_empty(), "{err}");
    }
}

#[test]
fn named_shares_and_a_same_named_reader_are_independent_in_both_modes() {
    for attached in [false, true] {
        let dir = PrivateDir::new();
        let site = dir.0.join("site");
        let photos = dir.0.join("photos");
        fs::create_dir(&site).unwrap();
        fs::create_dir(&photos).unwrap();
        fs::write(site.join("post"), b"blog").unwrap();
        fs::write(photos.join("beach"), b"photo").unwrap();
        let original = import_directory(&photos).unwrap();
        let host = attached.then(|| dir.spawn("host"));
        if attached {
            dir.wait_status("Foreground host");
        }
        let mut first = dir.spawn("share --as blog site");
        let review = first.notice(b"[y/N] ");
        assert_eq!(review.contains("This terminal owns all shares"), !attached);
        assert!(review.contains("collective unshare blog"));
        let blog = first.approve();
        let mut owner = if let Some(host) = host {
            first.after_link(0);
            host
        } else {
            first
        };
        dir.expect_link("link blog", &blog);
        let before = dir.ok("shares");
        dir.conflict("share --as BLOG photos");

        let mut second = dir.spawn("serve photos --as Album");
        let review = second.notice(b"[y/N] ");
        assert!(review.contains("Link name: Album") && review.contains("collective unshare Album"));
        assert!(review.contains("Closing this tab will NOT stop sharing"));
        assert_eq!(review.contains("first share terminal exits"), !attached);
        assert_eq!(dir.ok("shares"), before);
        assert!(dir.ok("status").contains("Serving: pending"));
        dir.conflict("share --as album site");
        assert!(
            dir.spawn("share --as extra site")
                .finish(1)
                .1
                .contains("Busy")
        );
        assert!(
            dir.spawn("link Album")
                .finish(1)
                .1
                .contains("No active share")
        );
        assert!(dir.spawn("unserve").finish(1).1.contains("Nothing changed"));
        assert!(dir.ok("unshare Album").contains("Pending share cancelled"));
        unknown(second);
        assert_eq!(dir.ok("shares"), before);

        let mut declined = dir.spawn("share --as Album photos");
        declined.notice(b"[y/N] ");
        declined.answer(b"n\n");
        assert!(declined.finish(1).0.is_empty());
        assert_eq!(dir.ok("shares"), before);
        let mut second = dir.spawn("share --as Album photos");
        let album = second.approve();
        second.after_link(0);
        assert_ne!(blog.peer(), album.peer());
        assert_eq!(album.root(), original.root().cid());
        fs::write(photos.join("beach"), b"new").unwrap();
        dir.spawn("commit").finish(2);
        let lifetime = if attached {
            "foreground host"
        } else {
            "first share terminal"
        };
        let listing = dir.ok("shares");
        assert_eq!(
            listing,
            format!(
                "Album  directory {}  anyone on this machine  {lifetime} until withdrawn or exit\n\
             blog  directory {}  anyone on this machine  {lifetime} until withdrawn or exit\n",
                album.root(),
                blog.root()
            )
        );
        assert!(dir.spawn("ls").finish(0).0.is_empty());
        let (out, details) = dir.spawn("shares --verbose").finish(0);
        assert_eq!(out, listing);
        assert!(details.contains("Share slots: 2/4 occupied"));
        for link in [&album, &blog] {
            assert!(details.contains(&format!(
                "Peer listener: {} | {}:",
                link.peer(),
                link.name()
            )));
        }
        for cmd in ["unshare", "unserve", "unshare album", "unserve missing"] {
            let (out, err) = dir.spawn(cmd).finish(1);
            assert!(
                out.is_empty()
                    && err.contains("collective shares")
                    && err.contains("Nothing changed")
            );
        }
        assert_eq!(dir.ok("shares"), listing);
        dir.expect_link("link Album --verbose", &album);
        assert!(
            dir.spawn_with_policy("link Album", true)
                .finish(2)
                .0
                .is_empty()
        );
        let mut join = dir.spawn(&format!("join {blog}"));
        let reader = if attached {
            join.finish(0);
            None
        } else {
            join.prompt();
            Some(join)
        };
        assert_eq!(dir.ok("ls"), "blog\n");
        assert!(dir.ok("shares").contains("also a joined reader"));
        let status = dir.ok("status");
        assert!(status.contains("Serving: 2 snapshots until 'collective unshare <name>'"));
        assert!(status.contains("Peer listeners: 2 (anyone on this machine)"));
        assert!(dir.spawn("link blog").finish(1).1.contains("--share"));
        dir.expect_link("link --share blog", &blog);
        dir.expect_link("link Album", &album);
        let edited = import_directory(&photos).unwrap();
        Peer::connect(&album).get(edited.root().cid(), 404);
        Peer::connect(&album).get(blog.root(), 404);
        let stalled = Peer::check_and_stall(&album, &original);
        let mut survivor = Peer::connect(&blog);
        let raw = survivor.get(blog.root(), 200);
        let result = dir.ok("unshare Album");
        assert!(result.contains("Stopped sharing Album") && result.contains("cannot be recalled"));
        assert!(result.contains(ONE_READER) && result.contains("collective unshare blog"));
        stalled.assert_closed(&album);
        assert!(!owner.exited());
        assert_eq!(survivor.get(blog.root(), 200), raw);
        assert!(
            dir.spawn("unshare Album")
                .finish(1)
                .1
                .contains("Nothing changed")
        );
        assert!(dir.spawn("link Album").finish(1).0.is_empty());
        assert_eq!(dir.spawn("open blog/post").finish(0).0, "blog");
        assert!(dir.ok("leave blog").contains("Still serving 1 snapshot"));
        if let Some(reader) = reader {
            reader.finish(0);
        }
        assert_eq!(dir.ok("shares"), before);
        dir.expect_link("link blog", &blog);
        dir.ok("unserve blog");
        survivor.assert_closed(&blog);
        if attached {
            assert!(dir.ok("status").contains("Foreground host (idle)"));
            dir.ok("stop");
            let (_, log) = owner.finish(0);
            assert!(!log.contains("blog") && !log.contains("Album") && !log.contains("beach"));
        } else {
            assert!(!dir.0.join("a/share/control.sock").exists());
            owner.after_link(0);
        }
    }
}

#[test]
fn a_second_review_keeps_the_first_terminal_until_the_last_entry_retires() {
    for end in ["decline", "disconnect", "confirm"] {
        let dir = PrivateDir::new();
        let (mut first, link) = dir.share();
        let mut other = dir.spawn("share --as other fixture");
        other.notice(b"[y/N] ");
        let remaining = dir.ok("unshare fixture");
        assert!(remaining.contains("Serving: pending"));
        assert!(TcpStream::connect(link.peer()).is_err());
        assert!(!first.exited());
        dir.conflict("host");
        match end {
            "decline" => {
                other.answer(b"n\n");
                assert!(other.finish(1).1.contains("Sharing declined"));
            }
            "disconnect" => {
                other.signal(Signal::INT);
                other.finish(130);
            }
            _ => {
                let active = other.approve();
                other.after_link(0);
                dir.expect_link("link other", &active);
                dir.ok("unshare other");
                assert!(TcpStream::connect(active.peer()).is_err());
            }
        }
        first.after_link(0);
        assert!(!dir.0.join("a/share/control.sock").exists());
        assert!(dir.ok("status").starts_with("Stopped."));
    }
}

#[tokio::test]
async fn four_independent_offers_end_with_the_owner_and_never_resume() {
    for attached in [false, true] {
        let dir = PrivateDir::new();
        let host = attached.then(|| dir.spawn("host"));
        if attached {
            dir.wait_status("Foreground host");
        }
        let (first, link) = dir.share();
        let mut owner = if let Some(host) = host {
            first.after_link(0);
            host
        } else {
            first
        };
        let mut links = vec![link];
        for name in ["next", "again", "fourth"] {
            let mut client = dir.spawn(&format!("serve --as {name} fixture"));
            links.push(client.approve());
            client.after_link(0);
        }
        let (out, err) = dir.spawn("share --as fifth missing").finish(1);
        assert!(out.is_empty() && err.contains("Share limit") && !err.contains("[y/N]"));
        assert_eq!(dir.ok("shares").lines().count(), 4);
        if !attached {
            // A prior single-offer client used STOP for bare unserve.
            assert!(
                crate::control::request(&dir.0.join("a/share"), 2, &[2])
                    .await
                    .unwrap()
                    .is_err()
            );
        }
        let mut peers = Vec::new();
        for link in &links {
            assert_eq!(link.root(), links[0].root());
            let mut peer = Peer::connect(link);
            peer.get(link.root(), 200);
            peers.push(peer);
        }
        dir.ok("unshare fixture");
        peers.remove(0).assert_closed(&links.remove(0));
        assert!(!owner.exited());
        assert_eq!(dir.ok("shares").lines().count(), 3);
        for (peer, link) in peers.iter_mut().zip(&links) {
            peer.get(link.root(), 200);
        }
        if attached {
            dir.ok("stop");
            owner.finish(0);
        } else {
            owner.signal(Signal::HUP);
            owner.after_link(130);
        }
        for (peer, link) in peers.into_iter().zip(&links) {
            peer.assert_closed(link);
        }
        let restarted = dir.spawn("host");
        dir.wait_status("Foreground host (idle)");
        assert!(dir.spawn("shares").finish(0).0.is_empty());
        assert!(
            dir.spawn("link next")
                .finish(1)
                .1
                .contains("No active share")
        );
        dir.ok("stop");
        restarted.finish(0);
    }
}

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

    pub(super) fn after_link(self, code: i32) {
        let (out, err) = self.collect(code);
        assert!(out.is_empty(), "{out}");
        assert!(
            err.contains("Serving ")
                && err.contains("No live updates. To withdraw: collective unshare"),
            "{err}"
        );
        assert!(!err.contains("collective://"));
    }
}

pub(in crate::session) struct Peer(BufReader<TcpStream>);

impl Peer {
    pub(in crate::session) fn connect(link: &PublicLink) -> Self {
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

    pub(in crate::session) fn get(&mut self, cid: &Cid, status: u16) -> Vec<u8> {
        let payload = GetObjectRequest::new(cid.clone()).encode();
        let body = encode_request_body(&OP_GET_OBJECT, &payload).unwrap();
        self.post(REQUEST_PATH, &body, status)
    }

    pub(in crate::session) fn check_and_stall(link: &PublicLink, snapshot: &Snapshot) -> Self {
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

    fn assert_closed(self, link: &PublicLink) {
        assert!(TcpStream::connect(link.peer()).is_err());
        self.assert_disconnected();
    }

    pub(in crate::session) fn assert_disconnected(mut self) {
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
        fs::write(town.join(".gitignore"), b".notes/\n").unwrap();
        fs::write(town.join(".notes/.hidden"), b"secret-text").unwrap();
        fs::write(town.join("map.bin"), vec![0xff; 65_536]).unwrap();
        let original = import_directory(&town).unwrap();
        let host = attached.then(|| dir.spawn("host --verbose"));
        if attached {
            dir.wait_status("Foreground host");
        }
        let mut client = dir.spawn_in("share --verbose ./town", &caller, false);
        let notice = client.notice(b"[y/N] ");
        for field in [
            "DRAFT PUBLIC",
            "Direct (loopback only; not anonymous)",
            town.to_str().unwrap(),
            "Actual folder, not a saved edition",
            "Working-folder exclusions and ignore rules do not apply",
            ".gitignore (8 B)",
            ".notes/empty/",
            ".notes/.hidden (11 B)",
            "map.bin (65536 B)",
            "Files: 3 | Size: 65555 B",
            "Donated: 0 B",
            "Anyone on this machine could read it",
            "keep copies",
            "Prepared",
            &original.root().cid().to_text(),
            "collective unshare",
        ] {
            assert!(notice.contains(field), "{notice}");
        }
        assert!(!notice.contains("secret-text") && !notice.contains("collective://"));
        assert_eq!(
            notice.contains("Closing this tab will NOT stop sharing"),
            attached
        );
        assert_eq!(notice.contains("foreground host exits"), attached);
        assert_eq!(notice.contains("Confirm within 5 minutes"), attached);
        assert_eq!(notice.contains("this terminal closes"), !attached);
        assert!(dir.ok("status").contains("Serving: pending"));
        let (out, conflict) = dir.spawn("serve --verbose town").finish(1);
        assert!(out.is_empty() && !conflict.contains("[y/N]"));
        assert!(
            conflict.contains("name conflict")
                && conflict.contains("collective status")
                && conflict.contains("--as")
        );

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
        for invalid in ["share", "serve", "share town extra", "serve town extra"] {
            let (out, err) = dir.spawn(invalid).finish(2);
            assert!(out.is_empty() && !err.contains("[y/N]"));
        }
        for invalid in [
            "unshare town extra",
            "unserve town extra",
            "unshare --all",
            "unserve --all",
        ] {
            let (out, err) = dir.spawn(invalid).finish(2);
            assert!(out.is_empty() && err.contains("collective status"));
            assert!(err.contains("collective unshare"));
        }
        let (status, err) = dir.spawn("status").collect(0);
        assert!(err.is_empty());
        for field in [
            "Serving: 1 snapshot until 'collective unshare'",
            "Donated: 0 B",
            "Announcing: no",
            &link.root().to_text(),
            "Peer listener: 1 (anyone on this machine)",
        ] {
            assert!(status.contains(field), "{status}");
        }
        assert!(dir.cache_report().contains(&link.peer().to_string()));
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
        let withdrawn = dir.ok("unshare");
        stalled.assert_closed(&link);
        assert!(withdrawn.contains("Others may still have copies"));
        assert!(withdrawn.contains("collective leave <alias>"));
        assert!(withdrawn.contains(ONE_READER));
        assert!(withdrawn.contains(if attached {
            "Foreground host still running"
        } else {
            "Standalone reader still running"
        }));
        if let Some(owner) = standalone {
            owner.after_link(0);
        }
        let status = dir.ok("status");
        assert!(status.contains(ONE_READER) && status.contains("Peer listener: none"));
        assert!(status.contains(&format!("Joined town at {}", link.root())));
        assert!(!status.contains("Snapshot:") && !status.contains(&link.peer().to_string()));
        for command in ["link town", "link --share town"] {
            let (out, err) = dir.spawn(command).finish(1);
            assert!(out.is_empty() && err.contains("No active share"));
        }
        let (listed, notice) = dir.spawn("ls town").finish(0);
        assert_eq!(listed, ".gitignore\n.notes/\nmap.bin\n");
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
        let fresh = dir.spawn("host");
        dir.wait_status("Foreground host (idle)");
        assert!(dir.ok("unshare").contains("No snapshot to withdraw"));
        dir.ok("stop");
        fresh.finish(0);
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
        assert!(dir.cache_report().contains(&link.peer().to_string()));
        assert!(dir.cache_report().contains("0 B used /"));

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
        let initial_cache = dir.cache_report();
        assert!(cold.contains(&format!("Joined town at {}", link.root())));
        assert!(cold.contains(&format!("Snapshot: town at {}", link.root())));
        assert!(cold.contains(if attached {
            "Foreground host"
        } else {
            "separate terminals"
        }));
        assert_eq!(dir.spawn("open town/page").finish(0).0, "1890\n");
        let warm = dir.ok("status");
        assert_eq!(cold, warm);
        let cache = dir.cache_report();
        assert_ne!(initial_cache, cache);
        assert!(cache.contains(&format!("{total} B used / {STORE_BYTES} B limit")));
        assert!(
            warm.contains("Donated: 0 B") && warm.contains("Offline copies: none | Announcing: no")
        );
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
        assert_eq!(dir.cache_report(), cache);

        let (left, err) = dir.spawn_with_policy("leave town", true).finish(0);
        assert!(
            err.is_empty()
                && left.contains("Left town.")
                && left.contains("Still serving 1 snapshot")
        );
        assert!(left.contains("collective unshare"));
        assert_eq!(left.contains("Foreground host still running"), attached);
        if let Some(reader) = reader {
            assert!(reader.finish(0).0.is_empty());
            let mut prompt = dir.spawn(&format!("join {link}"));
            prompt.prompt();
            prompt.answer(b"status\nleave --verbose town\n");
            let (output, notice) = prompt.finish(0);
            assert_eq!(output, cold);
            assert!(notice.contains(left.trim()) && notice.contains("Released the name"));
        }
        assert_eq!(dir.ok("status"), serving);
        for command in ["leave town", "open town/page"] {
            let (out, err) = dir.spawn(command).finish(1);
            assert!(out.is_empty() && err.contains("Not joined"));
        }
        assert_eq!(dir.ok("status"), serving);
        let peer = Peer::check_and_stall(&link, &snapshot);
        let (withdrawn, details) = dir.spawn("unshare --verbose").finish(0);
        assert!(details.contains("reader caches"));
        assert!(withdrawn.contains(if attached {
            "Foreground host still running"
        } else {
            "No sessions running"
        }));
        peer.assert_closed(&link);
        if let Some(owner) = standalone {
            owner.after_link(0);
        }
        assert_eq!(dir.ok("status"), idle);
        assert_eq!(fs::read(town.join("page")).unwrap(), b"1890\n");
        if let Some(host) = host {
            dir.ok("stop");
            let (_, log) = host.finish(0);
            assert!(log.contains("Reader left") && log.contains("Foreground host ended"));
            assert!(!log.contains("Sessions discarded:") && !log.contains("Transferred:"));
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
        fs::write(town.join(".hidden"), b"not printed").unwrap();
        let host = attached.then(|| dir.spawn("host"));
        if attached {
            dir.wait_status("Foreground host");
        }
        let idle = dir.ok("status");
        let root = import_directory(&town).unwrap().root().cid().to_text();
        for (command, response) in [
            ("share town", b"\n".as_slice()),
            ("serve town", b"\n"),
            ("share town", b""),
            ("serve town", b""),
            ("share --verbose town", b"n\n"),
            ("serve --verbose town", b"y no\n"),
        ] {
            let mut client = dir.spawn(command);
            let notice = client.notice(b"[y/N] ");
            assert!(notice.contains("Anyone on this machine") && notice.contains("keep copies"));
            assert!(notice.contains(".hidden (11 B)") && !notice.contains("not printed"));
            assert!(notice.contains(&root) && notice.contains("collective unshare"));
            assert_eq!(notice.contains("Prepared"), command.contains("--verbose"));
            assert_eq!(
                notice.contains("Closing this tab will NOT stop sharing"),
                attached
            );
            client.answer(response);
            let (out, err) = client.finish(1);
            assert!(out.is_empty() && err.contains("Nothing shared"));
            assert_eq!(err.contains("Foreground host still running"), attached);
            assert!(!err.contains("Serving ") && !err.contains("Stopped"));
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
            dir.spawn_with_policy("share town", true)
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
        dir.spawn("share not-for-display")
            .finish(2)
            .1
            .contains("Tor-only")
    );
    assert!(dir.ok("status").contains("Peer listener: none"));
    dir.ok("stop");
    host.finish(0);
}

#[test]
fn a_failed_link_write_reports_how_to_check_the_confirmed_share() {
    for attached in [false, true] {
        let dir = PrivateDir::new();
        fs::create_dir(dir.0.join("town")).unwrap();
        let host = attached.then(|| dir.spawn("host"));
        if attached {
            dir.wait_status("Foreground host");
        }
        let idle = dir.ok("status");
        for (command, withdraw) in [("share town", "unserve"), ("serve town", "unshare")] {
            let mut client = dir.spawn(command);
            client.notice(b"[y/N] ");
            {
                let _guard = SPAWN_LOCK.write().unwrap_or_else(PoisonError::into_inner);
                drop(client.0.as_mut().unwrap().stdout.take());
            }
            client.answer(b"y\n");
            let err = client.wait(1);
            assert!(err.contains("destination") && err.contains("collective status"));
            assert!(err.contains("collective unshare") && !err.contains("Nothing shared"));
            // Only the standalone owner exits with the failed writer.
            assert_eq!(dir.ok("status").contains("Serving: 1 snapshot"), attached);
            let result = dir.ok(withdraw);
            assert_eq!(result.contains("Sharing withdrawn"), attached);
            assert_eq!(result.contains("No snapshot to withdraw"), !attached);
            assert_eq!(dir.ok("status"), idle);
        }
        if let Some(host) = host {
            dir.ok("stop");
            host.finish(0);
        }
    }
}

#[tokio::test]
async fn a_bare_withdrawal_never_picks_between_two_possible_owners() {
    let dir = PrivateDir::new();
    let host = dir.spawn("host");
    dir.wait_status("Foreground host");
    let (address, _connection) = dir.start_listener();
    let standalone = crate::control::Server::bind(&dir.0.join("a/share")).unwrap();
    for command in ["unshare", "unserve", "unshare fixture", "unserve fixture"] {
        unknown(dir.spawn(command));
    }
    standalone.close().unwrap();
    assert!(dir.cache_report().contains(&address.to_string()));
    assert!(dir.ok("unserve").contains("Sharing withdrawn"));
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
    for changed in [false, true] {
        let reservation = Attachment::connect(&dir.0.join("a/host"))
            .await
            .unwrap()
            .reserve("town")
            .await
            .unwrap()
            .unwrap();
        let mut entries = import::Entries::new();
        if changed {
            entries.insert("extra".into(), Some(vec![1]));
        }
        let mut prepared = reservation.transfer(&root, entries).await.unwrap();
        if changed {
            assert_eq!(prepared.proposal().await.unwrap(), Err(Rejection::Failed));
        } else {
            prepared.proposal().await.unwrap().unwrap();
            assert!(dir.ok("status").contains("Serving: pending"));
            drop(prepared);
            // The owner must observe EOF and retire the name before reuse.
            dir.wait_status(&idle);
        }
        // An implicit parent gives the same root as the complete review. Do
        // not silently synthesize the missing directory from its child's path.
        let incomplete = import::Entries::from([("sub/page".into(), Some(vec![1]))]);
        let claimed = import::build(&incomplete).unwrap();
        let owner = dir.0.join("a/host");
        let reserve = async || {
            Attachment::connect(&owner)
                .await
                .unwrap()
                .reserve("town")
                .await
                .unwrap()
                .unwrap()
        };
        let mut partial = reserve()
            .await
            .transfer(claimed.root().cid(), incomplete)
            .await
            .unwrap();
        assert_eq!(partial.proposal().await.unwrap(), Err(Rejection::Failed));
        let mut replaced = reserve().await;
        replaced.id = crate::control::OfferId::new([0; 16], 1);
        assert!(
            replaced
                .transfer(&root, import::Entries::new())
                .await
                .is_err()
        );
        dir.wait_status(&idle);
    }
    fs::create_dir(dir.0.join("town")).unwrap();
    let mut pending = dir.spawn("share town");
    pending.notice(b"[y/N] ");
    dir.ok("unserve");
    unknown(pending);
    assert_eq!(dir.ok("status"), idle);
    dir.ok("stop");
    assert!(!host.finish(0).1.contains("Sharing confirmed"));
}

#[tokio::test]
async fn withdrawal_cancels_ready_and_a_delayed_withdrawal_cannot_select_a_replacement() {
    let dir = PrivateDir::new();
    let host = dir.spawn("host");
    dir.wait_status("Foreground host");
    let owner = dir.0.join("a/host");
    let reservation = Attachment::connect(&owner)
        .await
        .unwrap()
        .reserve("fixture")
        .await
        .unwrap()
        .unwrap();
    let id = reservation.id;
    let entries = import::Entries::new();
    let snapshot = import::build(&entries).unwrap();
    let mut ready = reservation
        .transfer(snapshot.root().cid(), entries)
        .await
        .unwrap();
    assert!(
        ready
            .proposal()
            .await
            .unwrap()
            .unwrap()
            .starts_with(id.bytes())
    );
    let mut delayed = Attachment::connect(&owner)
        .await
        .unwrap()
        .prepare(UNSERVE, b"fixture")
        .await
        .unwrap();
    assert_eq!(
        delayed.proposal().await.unwrap().unwrap(),
        [id.bytes(), b"fixture"].concat()
    );
    dir.ok("unserve");
    assert!(ready.commit().await.is_err());
    let (client, link) = dir.share();
    client.after_link(0);
    assert_eq!(delayed.commit().await.unwrap(), Err(Rejection::Conflict));
    Peer::connect(&link).get(link.root(), 200);
    dir.ok("stop");
    host.finish(0);
}

#[tokio::test]
async fn withdrawing_during_capture_waits_for_the_callers_stream_to_drain() {
    for attached in [false, true] {
        let dir = PrivateDir::new();
        let (owner, process) = if attached {
            let host = dir.spawn("host");
            dir.wait_status("Foreground host");
            (dir.0.join("a/host"), host)
        } else {
            (dir.0.join("a/share"), dir.share().0)
        };
        let mut reservation = Attachment::connect(&owner)
            .await
            .unwrap()
            .reserve("town")
            .await
            .unwrap()
            .unwrap();
        if !attached {
            dir.ok("unshare fixture");
        }
        let mut withdraw = Attachment::connect(&owner)
            .await
            .unwrap()
            .prepare(UNSERVE, &[])
            .await
            .unwrap();
        let id = withdraw.proposal().await.unwrap().unwrap();
        let mut receipt = std::pin::pin!(withdraw.commit());
        tokio::select! {
            reply = &mut receipt => panic!("early acknowledgement: {reply:?}"),
            result = reservation.review(pending::<()>()) => assert!(result.is_err()),
        }
        assert!(matches!(
            Attachment::connect(&owner)
                .await
                .unwrap()
                .reserve("town")
                .await
                .unwrap(),
            Err(Rejection::Conflict)
        ));
        assert!(dir.ok("status").contains("Shares draining: 1"));
        drop(reservation);
        assert_eq!(
            receipt.await.unwrap().unwrap(),
            [id.as_slice(), &[0, u8::from(!attached)]].concat()
        );
        if attached {
            assert!(dir.ok("status").contains("Serving: nothing"));
            dir.ok("stop");
            process.finish(0);
        } else {
            assert!(!owner.join("control.sock").exists());
            process.after_link(0);
        }
    }
}

#[test]
fn interrupting_or_stopping_pending_standalone_serve_reports_nothing_shared() {
    let dir = PrivateDir::new();
    let town = dir.0.join("town");
    fs::create_dir(&town).unwrap();
    fs::write(town.join("page"), b"1890\n").unwrap();

    for verbose in [false, true] {
        let mut client = dir.spawn(if verbose {
            "serve --verbose town"
        } else {
            "serve town"
        });
        client.notice(b"[y/N] ");
        assert!(dir.ok("status").contains("Serving: pending"));
        client.signal(Signal::INT);
        let (out, err) = client.finish(130);
        assert!(out.is_empty(), "{out}");
        assert!(
            err.contains("Standalone share ended. Nothing shared.")
                && err.contains("No sessions running."),
            "{err}"
        );
        assert!(!err.contains("Others may still have copies"), "{err}");
        assert!(!err.contains("Serving "), "{err}");
        assert_eq!(err.contains("Sessions discarded: 0."), verbose, "{err}");
        assert!(dir.ok("status").starts_with("Stopped."));
    }

    let mut pending = dir.spawn("serve town");
    pending.notice(b"[y/N] ");
    assert!(dir.ok("unshare town").contains("Pending share cancelled"));
    assert!(!dir.0.join("a/share/control.sock").exists());
    assert!(pending.finish(0).0.is_empty());

    let mut pending = dir.spawn("serve town");
    pending.notice(b"[y/N] ");
    assert!(dir.ok("stop").starts_with("Stopped."));
    let (out, err) = pending.finish(0);
    assert!(out.is_empty(), "{out}");
    assert!(
        err.contains("Standalone share ended. Nothing shared."),
        "{err}"
    );
    assert!(!err.contains("Others may still have copies"), "{err}");
    assert!(!err.contains("Serving "), "{err}");
    assert!(dir.ok("status").starts_with("Stopped."));

    let mut active = dir.spawn("serve town");
    active.notice(b"[y/N] ");
    active.approve();
    active.signal(Signal::INT);
    let (out, err) = active.collect(130);
    assert!(out.is_empty(), "{out}");
    assert!(
        err.contains("Standalone share ended. Others may still have copies."),
        "{err}"
    );
    assert!(!err.contains("Nothing shared"), "{err}");
    assert!(dir.ok("status").starts_with("Stopped."));
}
