//! Exercise one owner's limits and cancellation at the private IPC and
//! loopback peer boundaries. Delayed requests use explicit handoffs, not sleeps.

use std::net::TcpListener;

use collective_fs::draft::{directory::EntryKind, file::File};
use collective_host::{GetObjectRequest, OP_GET_OBJECT};
use collective_http::wire::{MEDIA_TYPE, encode_request_body};
use futures_util::FutureExt;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, BufReader};
use tokio::net::{TcpListener as Listener, TcpStream as Stream};
use tokio::time::timeout;

use super::join::{ARCHIVE_NAMES, Objects, child, join, publish, snapshot};
use super::open::{add, directory};
use super::*;
use crate::control::Attachment;

fn edition(objects: &mut Objects, name: &str, bytes: &[u8]) -> (Cid, Cid) {
    let file = add(objects, &File::inline(bytes).unwrap());
    let root = directory(objects, &[(name, EntryKind::File, &file)]);
    (root, file)
}

fn assert_no_dials(listener: TcpListener) {
    listener.set_nonblocking(true).unwrap();
    assert_eq!(
        listener.accept().unwrap_err().kind(),
        io::ErrorKind::WouldBlock
    );
}

#[tokio::test]
async fn local_listings_and_status_use_active_aliases_in_byte_order_without_reader_addresses() {
    let mut objects = Objects::new();
    let (a, _) = edition(&mut objects, "page", b"one");
    let (z, _) = edition(&mut objects, "second", b"two");
    let (a_bytes, z_bytes) = (objects[&a].len(), objects[&z].len());
    let expected = vec![a.clone(), z.clone()];
    let (_, requests) = publish(objects, move |peer| {
        let dir = PrivateDir::new();
        let empty = || {
            let (out, err) = dir.spawn("ls").finish(0);
            assert!(out.is_empty());
            assert_eq!(err, "No collections joined. Try collective join '<link>'.\n");
        };
        empty();
        assert!(!dir.0.join("a").exists());
        let host = dir.spawn("host");
        dir.wait_status("Foreground host");
        let (client, share) = dir.share();
        client.after_link(0);
        for operation in ["storage backup archive --key-fd 3", "storage reconcile"] {
            let (out, err) = dir.spawn(operation).finish(1);
            assert!(
                out.is_empty() && err.contains("Stop the foreground host"),
                "{err}"
            );
        }
        assert!(!dir.0.join("archive").exists());
        empty();
        dir.spawn(&join(&a, "alpha", peer)).finish(0);
        assert_eq!(dir.ok("ls"), "alpha\n");
        dir.spawn(&join(&z, "Zed", peer)).finish(0);
        assert_eq!(dir.ok("ls"), "Zed\nalpha\n");
        let (summary, details) = dir.spawn("status --verbose").finish(0);
        assert_eq!(summary, dir.ok("status"));
        assert_eq!(
            summary,
            format!(
                "Owner: Foreground host | Readers: 2 joined\n\
                 Joined Zed at {z} (root verified).\nJoined alpha at {a} (root verified).\n\n\
                 Serving: 1 snapshot until 'collective unshare' or the host exits.\n\
                 Snapshot: fixture at {}\nPeer listener: 1 (anyone on this machine)\n\n\
                 DRAFT PUBLIC | Network: Direct (loopback only; not anonymous) | Donated: 0 B\n\
                 Evictable RAM cache, never served | Offline copies: none | Announcing: no\n\
                 Close one reader: collective leave <alias> | End all: collective stop\n",
                share.root()
            )
        );
        assert!(details.starts_with(&format!(
                "Control: this account only | Reader slots: 2/8 occupied\n\
                 Cache: {} B used / {STORE_BYTES} B limit (16 MiB shared; counts can overlap)\n  Zed: {z_bytes} B cached\n  alpha: {a_bytes} B cached\nShare slots: 1/4 occupied",
                z_bytes + a_bytes
        )));
        assert!(details.contains(&format!("Peer listener: {} | fixture:", share.peer())));
        assert!(!details.contains(&peer.to_string()));
        dir.ok("leave Zed");
        assert_eq!(dir.ok("ls"), "alpha\n");
        dir.ok("leave alpha");
        empty();
        dir.ok("stop");
        host.finish(0);
    })
    .await;
    assert_eq!(requests, expected);
}

#[tokio::test]
async fn host_names_change_only_the_local_reader_and_conflicts_precede_duplicate_roots() {
    let (sam, mut objects) = snapshot();
    let archive = child(&objects, &sam, "archive");
    let nested = child(&objects, &archive, "other.txt");
    let (lee, page) = edition(&mut objects, "other.txt", b"Lee");
    let expected = vec![sam.clone(), lee.clone(), archive, nested, page];
    let recorded = publish(objects, move |peer| {
        let dir = PrivateDir::new();
        let host = dir.spawn("host");
        dir.wait_status("Foreground host");
        let (client, share) = dir.share();
        client.after_link(0);
        let link = PublicLink::new(sam.clone(), "not-for-display", peer).unwrap();
        let (_, notice) = dir.spawn(&format!("join --as blog {link}")).finish(0);
        assert!(notice.contains(&format!("Joined blog at {sam}")));
        assert!(notice.contains("Try: collective open blog/page-07.txt"));
        dir.spawn(&join(&lee, "blog", peer)).finish(0);
        assert_eq!(dir.ok("ls"), "blog\nblog-2\n");
        let before = dir.spawn("status --verbose").finish(0);

        let trap = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        let other = trap.local_addr().unwrap();
        let repeat = PublicLink::new(sam.clone(), "different", other).unwrap();
        let fresh = PublicLink::new(Cid::from_draft_sha256(b"new"), "blog", other).unwrap();
        for command in [
            format!("join --as BLOG-2 {repeat}"),
            format!("join --as blog {fresh}"),
            "rename blog-2 Blog".into(),
        ] {
            let (out, error) = dir.spawn(&command).finish(1);
            assert!(
                out.is_empty()
                    && error.contains("collective ls")
                    && error.contains("choose another")
            );
        }
        for name in ["sam-blog", "Blog"] {
            let (_, notice) = dir.spawn(&format!("join --as {name} {repeat}")).finish(0);
            assert!(notice.contains(&format!("Already joined blog at {sam}")));
            assert!(notice.contains(&format!("collective rename blog {name}")));
        }
        dir.ok("rename blog blog");
        assert_eq!(dir.spawn("status --verbose").finish(0), before);

        let stale = Handle::current().block_on(async {
            let client = Attachment::connect(&dir.0.join("a/host")).await.unwrap();
            let mut staged = client
                .prepare(Role::Reader as u8, repeat.to_string().as_bytes())
                .await
                .unwrap();
            staged.proposal().await.unwrap().unwrap();
            staged
        });
        dir.ok("rename blog Blog");
        assert_eq!(
            Handle::current().block_on(stale.commit()).unwrap(),
            Err(Rejection::Busy)
        );
        assert!(dir.spawn("ls blog").finish(1).1.contains("Not joined"));
        dir.ok("rename Blog fixture");
        dir.ok("rename fixture sam-blog");
        dir.ok("rename blog-2 archive");
        assert_eq!(dir.ok("ls"), "archive\nsam-blog\n");
        assert!(
            dir.spawn("rename blog other")
                .finish(1)
                .1
                .contains("Not joined")
        );
        let status = dir.ok("status");
        assert!(status.contains(&format!("Snapshot: fixture at {}", share.root())));
        assert!(dir.0.join("fixture").is_dir());
        assert!(status.contains(&format!("Joined sam-blog at {sam}")));
        assert!(status.contains(&format!("Joined archive at {lee}")));
        assert_eq!(dir.cache_report().lines().nth(1), before.1.lines().nth(1));
        assert_eq!(
            dir.spawn("open sam-blog/archive/other.txt").finish(0).0,
            "unrelated"
        );
        assert_eq!(dir.spawn("open archive/other.txt").finish(0).0, "Lee");
        Peer::connect(&share).get(&sam, 404);
        assert_no_dials(trap);
        dir.ok("stop");
        host.finish(0);
    })
    .await;
    assert_eq!(recorded, (2, expected));
}

#[tokio::test]
async fn prompt_navigation_never_retries_a_child_as_an_alias() {
    let mut objects = Objects::new();
    let (band, band_page) = edition(&mut objects, "page", b"Band\n");
    let (music, song) = edition(&mut objects, "page", b"Waltz\n");
    let archive = directory(&mut objects, &[]);
    let town = directory(
        &mut objects,
        &[
            ("archive", EntryKind::Directory, &archive),
            ("music", EntryKind::Directory, &band),
        ],
    );
    let expected = vec![town.clone(), archive, music.clone(), band, band_page, song];
    let (_, requests) = publish(objects, move |peer| {
        let dir = PrivateDir::new();
        let mut reader = dir.spawn(&join(&town, "town", peer));
        assert!(reader.prompt().ends_with("[/] reader> "));
        assert!(reader.at_prompt("cd town").ends_with("[/town] reader> "));
        let here = "[/town/archive] reader> ";
        assert!(reader.at_prompt("cd archive").ends_with(here));
        let added = reader.at_prompt(&join(&music, "music", peer));
        assert!(added.contains("'cd /' then 'ls music'") && added.ends_with(here));
        assert_eq!(dir.ok("ls"), "music\ntown\n");
        assert_eq!(dir.spawn("ls town").finish(0).0, "archive/\nmusic/\n");
        for command in ["open music/page", "ls music", "cd music"] {
            let failure = reader.at_prompt(command);
            assert!(
                failure.contains("exit 3") && failure.ends_with(here),
                "{failure}"
            );
        }
        assert_eq!(reader.at_prompt("cd /"), "[/] reader> ");
        assert_eq!(reader.at_prompt("ls"), "[/] reader> ");
        assert!(reader.at_prompt("cd town").ends_with("[/town] reader> "));
        let wrong_kind = reader.at_prompt("cd music/page");
        assert!(wrong_kind.contains("Not a directory") && wrong_kind.ends_with("[/town] reader> "));
        assert!(reader.at_prompt("ls music").ends_with("[/town] reader> "));
        let receipt = reader.at_prompt("open music/page");
        assert!(receipt.contains(&format!("VERIFIED town/music/page against {town} (5 B)")));
        assert!(
            reader
                .at_prompt("cd music")
                .ends_with("[/town/music] reader> ")
        );
        let left = reader.at_prompt("leave\nopen music/page");
        assert!(left.contains("Left town.") && left.ends_with("[/] reader> "));
        assert!(reader.at_prompt("leave").contains("exit 2"));
        assert!(reader.at_prompt("help").contains("cd music"));
        let receipt = reader.at_prompt("open music/page");
        assert!(receipt.contains(&format!("VERIFIED music/page against {music} (6 B)")));
        reader.enter("leave music");
        assert_eq!(reader.finish(0).0, "music\ntown\npage\nBand\nWaltz\n");
    })
    .await;
    assert_eq!(requests, expected);
}

#[tokio::test]
async fn external_leave_wakes_only_the_current_directory_and_discards_partial_input() {
    let (root, objects) = snapshot();
    let archive = child(&objects, &root, "archive");
    let expected = vec![root.clone(), archive.clone()];
    let (_, requests) = publish(objects, move |peer| {
        let dir = PrivateDir::new();
        let (share, _) = dir.share();
        dir.wait_status("Serving: 1 snapshot");
        let mut owner = dir.spawn(&join(&root, "town", peer));
        owner.prompt();
        let other = join(&archive, "books", peer);
        owner.at_prompt(&other);
        owner.at_prompt("cd town/archive");
        dir.ok("leave books");
        assert_eq!(
            owner.at_prompt("ls"),
            "DRAFT PUBLIC | Local cache; 0 peer requests\n[/town/archive] reader> "
        );
        owner.at_prompt(&other);
        owner
            .0
            .as_mut()
            .unwrap()
            .stdin
            .as_mut()
            .unwrap()
            .write_all(b"open books/")
            .unwrap();
        dir.ok("leave town");
        assert_eq!(owner.prompt(), "\nLeft town. Returned to /.\n[/] reader> ");
        assert_eq!(owner.at_prompt("ls"), "[/] reader> ");
        dir.ok("leave books");
        assert_eq!(owner.finish(0).0, format!("{ARCHIVE_NAMES}books\n"));
        assert!(dir.ok("status").contains("Serving: 1 snapshot"));
        dir.ok("unshare");
        share.after_link(0);
    })
    .await;
    assert_eq!(requests, expected);
}

#[tokio::test]
async fn reservations_serialize_aliases_and_duplicates_keep_the_original_route_even_when_full() {
    let mut objects = Objects::new();
    let editions: Vec<_> = (0..9)
        .map(|i| edition(&mut objects, "page", &[b'a' + i]))
        .collect();
    let mut expected: Vec<_> = editions[..8].iter().map(|(root, _)| root.clone()).collect();
    expected.extend([
        editions[7].0.clone(),
        editions[0].1.clone(),
        editions[8].0.clone(),
    ]);
    let (_, requests) = publish(objects, move |peer| {
        let dir = PrivateDir::new();
        let host = dir.spawn("host --verbose");
        dir.wait_status("Foreground host");
        let trap = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        let other = trap.local_addr().unwrap();
        let name = "A".repeat(32);
        let lower = name.to_ascii_lowercase();
        let stem = &lower[..30];
        for (i, (root, _)) in editions[..7].iter().enumerate() {
            let label = if i == 0 { &name } else { &lower };
            let alias = if i == 0 {
                name.clone()
            } else {
                format!("{stem}-{}", i + 1)
            };
            let (out, notice) = dir.spawn(&join(root, label, peer)).finish(0);
            assert!(out.is_empty() && notice.contains(&format!("Joined {alias} at {root}")));
        }
        assert!(
            dir.spawn(&format!("ls {lower}"))
                .finish(1)
                .1
                .contains("Not joined")
        );
        let before = dir.ok("status");
        let aliases = dir.ok("ls");
        let eighth = Join {
            link: PublicLink::new(editions[7].0.clone(), &lower, peer).unwrap(),
            requested: None,
        };
        let staged = Handle::current().block_on(async {
            let client = Attachment::connect(&dir.0.join("a/host")).await.unwrap();
            let mut staged = client
                .prepare(Role::Reader as u8, &eighth.encode())
                .await
                .unwrap();
            let proposal = staged.proposal().await.unwrap().unwrap();
            assert_eq!(
                reader::check(&eighth, &proposal).unwrap().0,
                format!("{stem}-8")
            );
            let explicit = Join {
                link: eighth.link.clone(),
                requested: Some(lower.clone()),
            };
            assert!(matches!(
                reader::check(&explicit, &proposal),
                Err(Error::Unknown)
            ));
            staged
        });
        let pending = dir.ok("status");
        assert!(pending.contains("7 joined, 1 joining, 0 leaving"));
        assert!(!pending.contains(&editions[7].0.to_text()));
        assert!(
            dir.spawn(&format!("rename {name} {stem}-8"))
                .finish(1)
                .1
                .contains("Busy")
        );
        dir.ok(&format!("rename {name} {lower}"));
        dir.ok(&format!("rename {lower} {name}"));
        assert_eq!(dir.ok("ls"), aliases);
        let ninth = join(&editions[8].0, &lower, other);
        assert!(dir.spawn(&ninth).finish(1).1.contains("Busy"));
        let duplicate = join(&editions[0].0, "different", other);
        assert!(dir.spawn(&duplicate).finish(0).1.contains("Already joined"));
        drop(staged);
        dir.wait_status(&before);

        dir.spawn(&format!("join {}", eighth.link)).finish(0);
        let full = dir.ok("status");
        assert!(full.contains("8 joined"));
        assert!(dir.cache_report().contains("8/8 occupied"));
        assert!(
            dir.spawn(&ninth)
                .finish(1)
                .1
                .contains("Reader limit reached")
        );
        let (out, notice) = dir.spawn(&duplicate).finish(0);
        assert!(
            out.is_empty()
                && notice.contains(&format!("Already joined {name} at {}", editions[0].0))
        );
        assert!(notice.contains("Peer hint unchanged"));
        assert_eq!(dir.ok("status"), full);
        assert_eq!(dir.spawn(&format!("open {name}/page")).finish(0).0, "a");
        dir.ok(&format!("leave {stem}-2"));
        let notice = dir.spawn(&join(&editions[8].0, &lower, peer)).finish(0).1;
        assert!(notice.contains(&format!("Joined {stem}-2 at {}", editions[8].0)));
        assert_no_dials(trap);
        dir.ok("stop");
        assert!(host.finish(0).1.contains("Sessions discarded: 8"));
    })
    .await;
    assert_eq!(requests, expected);
}

#[tokio::test]
async fn standalone_readers_share_only_verified_cids_and_leave_releases_only_one_claim() {
    let (root, objects) = snapshot();
    let archive = child(&objects, &root, "archive");
    let file = child(&objects, &archive, "other.txt");
    let shared = objects[&archive].len() + objects[&file].len();
    let total = objects[&root].len() + shared;
    let expected = vec![root.clone(), archive.clone(), file.clone()];
    let recorded = publish(objects, move |peer| {
        let dir = PrivateDir::new();
        let mut owner = dir.spawn(&join(&root, "town", peer));
        owner.prompt();
        dir.spawn("ls town/archive").finish(0);
        let trap = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        let command = join(&archive, "town", trap.local_addr().unwrap());
        assert!(dir.spawn(&command).finish(1).1.contains("join <link>"));
        let notice = owner.at_prompt(&command);
        assert!(notice.contains(&format!("Joined town-2 at {archive}")));
        assert!(
            dir.spawn("open town/other.txt")
                .finish(3)
                .1
                .contains("No such name")
        );
        assert_eq!(
            dir.spawn("open town/archive/other.txt").finish(0).0,
            "unrelated"
        );
        for _ in 0..2 {
            let (out, notice) = dir.spawn("open town-2/other.txt").finish(0);
            assert_eq!(out, "unrelated");
            assert!(
                notice.contains(&format!("against {archive}"))
                    && notice.contains("0 peer requests")
            );
        }
        let status = dir.ok("status");
        assert!(status.contains(&format!("Joined town at {root} (root verified)")));
        assert!(status.contains(&format!("Joined town-2 at {archive} (root verified)")));
        let cache = dir.cache_report();
        assert!(cache.contains(&format!("town: {total} B cached")));
        assert!(cache.contains(&format!("town-2: {shared} B cached")));
        assert!(cache.contains(&format!("{total} B used / {STORE_BYTES} B limit")));
        let invalid = PublicLink::new(file, "town", trap.local_addr().unwrap()).unwrap();
        assert!(
            owner
                .at_prompt(&format!("join --as bad {invalid}"))
                .contains("exit 7")
        );
        assert_eq!(dir.ok("status"), status);
        assert_eq!(dir.cache_report(), cache);
        assert!(
            dir.ok("leave town")
                .contains("Standalone reader still running")
        );
        let remaining = dir.ok("status");
        assert!(!remaining.contains(&root.to_text()));
        assert!(dir.cache_report().contains(&format!("{shared} B used /")));
        assert!(
            owner
                .at_prompt("open town-2/other.txt")
                .contains("0 peer requests")
        );
        dir.ok("leave town-2");
        assert_eq!(owner.finish(0).0, "unrelated");
        assert!(dir.ok("status").starts_with("Stopped."));
        assert_no_dials(trap);
    })
    .await;
    assert_eq!(recorded, (1, expected));
}

#[tokio::test]
async fn lru_skips_in_use_objects_and_evicts_all_overlapping_claims_at_once() {
    let cache = cache::Cache::new(9);
    let a = Cid::from_draft_sha256(b"aaa");
    let b = Cid::from_draft_sha256(b"bbb");
    let c = Cid::from_draft_sha256(b"ccc");
    let d = Cid::from_draft_sha256(b"ddd");
    let admit = async |slot, cid: &Cid, raw: &[u8]| {
        cache.admit(slot, cid, raw.into()).await.unwrap().unwrap()
    };
    let pin = admit(0, &a, b"aaa").await;
    admit(0, &b, b"bbb").await;
    admit(1, &c, b"ccc").await;
    admit(1, &b, b"bbb").await;
    admit(2, &d, b"ddd").await;
    assert_eq!(cache.store.live_object_cids(), [a, b, d.clone()].into());
    assert_eq!(&cache.usage().await.readers[..3], &[6, 3, 3]);

    drop(pin);
    let e = Cid::from_draft_sha256(b"eeeeee");
    admit(2, &e, b"eeeeee").await;
    assert_eq!(cache.store.live_object_cids(), [d, e].into());
    let usage = cache.usage().await;
    assert_eq!(&usage.readers[..3], &[0, 0, 9]);
    assert_eq!(usage.total, 9);
}

// Keep the socket to control when (and whether) the verified object arrives.
async fn request(listener: &Listener, cid: &Cid) -> Stream {
    timeout(WAIT, async {
        let mut peer = BufReader::new(listener.accept().await.unwrap().0);
        let mut header = String::new();
        while !header.ends_with("\r\n\r\n") {
            assert_ne!(peer.read_line(&mut header).await.unwrap(), 0);
        }
        let payload = GetObjectRequest::new(cid.clone()).encode();
        let expected = encode_request_body(&OP_GET_OBJECT, &payload).unwrap();
        let mut body = vec![0; expected.len()];
        peer.read_exact(&mut body).await.unwrap();
        assert_eq!(body, expected);
        peer.into_inner()
    })
    .await
    .unwrap()
}

async fn reply(peer: &mut Stream, raw: &[u8]) -> io::Result<()> {
    let head = format!(
        "HTTP/1.1 200 OK\r\nContent-Type: {MEDIA_TYPE}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        raw.len()
    );
    peer.write_all(&[head.as_bytes(), raw].concat()).await
}

async fn supply(listener: &Listener, root: &Cid, objects: &Objects) {
    reply(&mut request(listener, root).await, &objects[root])
        .await
        .unwrap();
}

#[tokio::test]
async fn prompt_follows_the_selected_reader_through_rename_and_reuse_during_cd() {
    let (sam, mut objects) = snapshot();
    let archive = child(&objects, &sam, "archive");
    let file = child(&objects, &archive, "other.txt");
    let (lee, _) = edition(&mut objects, "other.txt", b"Lee");
    let dir = PrivateDir::new();
    let listener = Listener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let peer = listener.local_addr().unwrap();
    let first = PublicLink::new(sam.clone(), "blog", peer).unwrap();
    let second = PublicLink::new(lee.clone(), "blog", peer).unwrap();
    let mut owner = dir.spawn(&format!("join --as sam {first}"));
    supply(&listener, &sam, &objects).await;
    assert!(owner.prompt().contains("Joined sam at"));
    let add = format!("join --as archive {second}");
    assert!(
        dir.spawn(&add)
            .finish(1)
            .1
            .contains("owning reader> prompt")
    );
    owner.enter(&format!("{add} --verbose"));
    supply(&listener, &lee, &objects).await;
    let joined = owner.prompt();
    assert!(joined.contains("Joined archive at") && joined.ends_with("[/] reader> "));

    owner.enter("cd sam/archive");
    let mut pending = request(&listener, &archive).await;
    dir.ok("rename sam sam-blog");
    dir.ok("rename archive sam");
    reply(&mut pending, &objects[&archive]).await.unwrap();
    assert!(owner.prompt().ends_with("[/sam-blog/archive] reader> "));
    dir.ok("rename sam-blog Sam-Blog");
    assert!(owner.prompt().ends_with("[/Sam-Blog/archive] reader> "));
    let here = "[/friends/archive] reader> ";
    assert!(owner.at_prompt("rename Sam-Blog friends").ends_with(here));
    assert!(
        owner
            .at_prompt("help")
            .contains("relative to /friends/archive")
    );
    for command in ["rename friends SAM", &format!("join --as sam {first}")] {
        let failure = owner.at_prompt(command);
        assert!(failure.contains("exit 1") && failure.ends_with(here));
    }
    let duplicate = owner.at_prompt(&format!("join --as books {first}"));
    assert!(
        duplicate.contains("Already joined friends") && duplicate.contains("rename friends books")
    );
    assert!(duplicate.ends_with(here));
    assert!(owner.at_prompt("open sam/other.txt").contains("exit 3"));
    owner.enter("open other.txt");
    supply(&listener, &file, &objects).await;
    assert!(
        owner
            .prompt()
            .contains(&format!("VERIFIED friends/archive/other.txt against {sam}"))
    );
    assert!(owner.at_prompt("leave").ends_with("[/] reader> "));
    assert_eq!(dir.ok("ls"), "sam\n");
    dir.ok("leave sam");
    assert_eq!(owner.finish(0).0, "unrelated");
}

#[tokio::test]
async fn external_leave_cancels_cd_and_drops_queued_commands_before_alias_reuse() {
    let (town, mut objects) = snapshot();
    let archive = child(&objects, &town, "archive");
    let (music, _) = edition(&mut objects, "page", b"Waltz");
    let (new, page) = edition(&mut objects, "page", b"new");
    let dir = PrivateDir::new();
    let listener = Listener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let peer = listener.local_addr().unwrap();
    let mut owner = dir.spawn(&join(&town, "town", peer));
    supply(&listener, &town, &objects).await;
    owner.prompt();
    owner.enter(&join(&music, "music", peer));
    supply(&listener, &music, &objects).await;
    owner.prompt();
    owner.at_prompt("cd town");
    let replacement = join(&new, "town", peer);
    owner.enter(&format!(
        "cd archive\nopen music/page\n{replacement}\nopen town/page\nleave music"
    ));
    let mut late = request(&listener, &archive).await;
    dir.ok("leave town");
    assert_eq!(
        timeout(WAIT, late.read(&mut [0])).await.unwrap().unwrap(),
        0
    );
    let reset = owner.prompt();
    assert!(
        reset.ends_with("Left town. Returned to /.\n[/] reader> "),
        "{reset}"
    );
    assert_eq!(dir.ok("ls"), "music\n");
    owner.enter(&replacement);
    supply(&listener, &new, &objects).await;
    let joined = owner.prompt();
    assert!(joined.contains(&format!("Joined town at {new}")) && joined.ends_with("[/] reader> "));
    owner.enter("open town/page");
    supply(&listener, &page, &objects).await;
    assert!(
        owner
            .prompt()
            .contains(&format!("VERIFIED town/page against {new}"))
    );
    dir.ok("stop");
    assert_eq!(owner.finish(0).0, "new");
}

async fn add_root(
    sessions: &Sessions<Preview>,
    listener: &Listener,
    objects: &Objects,
    root: &Cid,
) -> Reply {
    let link = PublicLink::new(root.clone(), "town", listener.local_addr().unwrap()).unwrap();
    let text = link.to_string();
    let (result, ()) = tokio::join!(
        sessions.join(text.as_bytes(), None),
        supply(listener, root, objects)
    );
    result.unwrap()
}

#[tokio::test]
async fn an_unfit_join_does_not_evict_and_a_verified_read_can_finish_uncached() {
    let mut objects = Objects::new();
    let (a, file) = edition(&mut objects, "page", &[42; 512]);
    let (b, _) = edition(&mut objects, "page", b"b");
    let (c, _) = edition(&mut objects, "a-longer-name", b"c");
    let budget = (objects[&a].len() + objects[&b].len()) as u64;
    let listener = Listener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let mut sessions = Sessions::new(Owner::Host, Preview, false).unwrap();
    sessions.readers = Readers::new(budget);
    let add = async |root: &Cid| add_root(&sessions, &listener, &objects, root).await;
    add(&a).await.unwrap();
    add(&b).await.unwrap();
    let before = sessions.status().await.unwrap();
    let action = Action::Open("town/page".into());
    let read = sessions.dispatch(&action);
    tokio::pin!(read);
    let mut pending = tokio::select! {
        peer = request(&listener, &file) => peer,
        _ = &mut read => panic!("read did not wait for its file"),
    };
    assert_eq!(add(&c).await, Err(Rejection::Busy));
    assert_eq!(sessions.status().await.unwrap(), before);
    reply(&mut pending, &objects[&file]).await.unwrap();
    let Response::File(result) = read.await.unwrap() else {
        panic!("missing verified result")
    };
    assert_eq!(result.bytes.unwrap(), [42; 512]);
    assert_eq!(sessions.status().await.unwrap(), before);
    add(&c).await.unwrap();
    let after = sessions.readers.status().await;
    assert_eq!(after.total, objects[&c].len() as u64);
    assert_eq!(after.joined.len(), 3);
    assert_eq!(after.joined[2].alias, "town-3");
    assert_eq!(after.joined[0].used + after.joined[1].used, 0);
}

#[tokio::test]
async fn a_draining_reader_is_hidden_but_still_occupies_its_slot_until_handoff_stops() {
    let mut objects = Objects::new();
    let listener = Listener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let sessions = Sessions::new(Owner::Host, Preview, false).unwrap();
    for n in 0..8 {
        let (root, _) = edition(&mut objects, "page", &[n]);
        add_root(&sessions, &listener, &objects, &root)
            .await
            .unwrap();
    }
    let list = Action::List("town".into());
    let action = Action::Leave("town".into());
    let location = sessions.readers.select(&list).unwrap().watch();
    // A lost control request during the drain must not strand a closed slot.
    let first = sessions.dispatch(&list).await.unwrap();
    assert!(sessions.dispatch(&action).now_or_never().is_none());
    drop(first);
    assert!(!location.active().await.unwrap().is_cancelled());
    let Response::Listing(Ok(result)) = sessions.dispatch(&list).await.unwrap() else {
        panic!("expected a verified listing")
    };
    let mut leave = std::pin::pin!(sessions.dispatch(&action));
    assert!(leave.as_mut().now_or_never().is_none());
    assert!(result.delivery.as_ref().unwrap().cancel.is_cancelled());
    let status = sessions.readers.status().await;
    assert_eq!((status.joined.len(), status.leaving), (7, 1));
    assert!(status.joined.iter().all(|r| r.alias != "town"));
    assert!(matches!(
        sessions.dispatch(&list).await.unwrap(),
        Response::Reply(Err(Rejection::NotJoined))
    ));
    let (ninth, _) = edition(&mut objects, "page", b"new");
    let join = Join {
        link: PublicLink::new(ninth.clone(), "town", listener.local_addr().unwrap()).unwrap(),
        requested: None,
    };
    assert_eq!(
        sessions.join(&join.encode(), None).await.unwrap(),
        Err(Rejection::ReaderLimit)
    );
    assert_eq!(
        sessions
            .join(format!("--as Town {}", join.link).as_bytes(), None)
            .await
            .unwrap(),
        Err(Rejection::AliasTaken)
    );
    let rename = Action::rename("town-2", "TOWN").unwrap();
    assert!(matches!(
        sessions.dispatch(&rename).await.unwrap(),
        Response::Reply(Err(Rejection::AliasTaken))
    ));
    drop(result);
    assert!(matches!(leave.await.unwrap(), Response::Reply(Ok(_))));
    let receipt = add_root(&sessions, &listener, &objects, &ninth)
        .await
        .unwrap();
    assert_eq!(reader::check(&join, &receipt[1..]).unwrap().0, "town");
    assert!(location.active().await.is_none());
}

#[tokio::test]
async fn leave_drains_a_delayed_read_before_alias_reuse_without_cancelling_the_other_read() {
    let mut objects = Objects::new();
    let (old, old_page) = edition(&mut objects, "page", b"old");
    let (music, song) = edition(&mut objects, "page", b"Waltz");
    let (new, new_page) = edition(&mut objects, "page", b"new");
    let dir = PrivateDir::new();
    let host = dir.spawn("host");
    dir.wait_status("Foreground host");
    let listener = Listener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let peer = listener.local_addr().unwrap();
    for (alias, root) in [("town", &old), ("music", &music)] {
        let client = dir.spawn(&join(root, alias, peer));
        supply(&listener, root, &objects).await;
        client.finish(0);
    }
    let first = dir.spawn("open town/page");
    let mut late = request(&listener, &old_page).await;
    let second = dir.spawn("open music/page");
    let mut concurrent = request(&listener, &song).await;
    assert!(dir.spawn("open town/page").finish(1).1.contains("Busy"));
    assert!(dir.spawn("ls music").finish(1).1.contains("Busy"));
    assert_eq!(dir.ok("ls"), "music\ntown\n");
    assert!(dir.ok("status").contains("2 joined"));
    dir.ok("rename music songs");
    dir.ok("leave town");
    let (out, error) = first.finish(1);
    assert!(out.is_empty() && error.contains("Not joined"));
    assert_eq!(
        timeout(WAIT, late.read(&mut [0])).await.unwrap().unwrap(),
        0
    );

    let replacement = dir.spawn(&join(&new, "town", peer));
    supply(&listener, &new, &objects).await;
    assert!(
        replacement
            .finish(0)
            .1
            .contains(&format!("Joined town at {new}"))
    );
    dir.ok("rename town music");
    if let Err(error) = reply(&mut late, &objects[&old_page]).await {
        assert!(matches!(
            error.kind(),
            io::ErrorKind::BrokenPipe | io::ErrorKind::ConnectionReset
        ));
    }
    reply(&mut concurrent, &objects[&song]).await.unwrap();
    let (out, notice) = second.finish(0);
    assert_eq!(out, "Waltz");
    assert!(notice.contains(&format!("VERIFIED music/page against {music}")));
    let expected = objects[&music].len() + objects[&song].len() + objects[&new].len();
    let status = dir.ok("status");
    assert!(dir.cache_report().contains(&format!("{expected} B used /")));
    assert!(!status.contains(&old.to_text()));
    let read = dir.spawn("open music/page");
    supply(&listener, &new_page, &objects).await;
    let (out, notice) = read.finish(0);
    assert_eq!(out, "new");
    assert!(notice.contains(&format!("against {new}")));
    dir.ok("stop");
    host.finish(0);
}

#[tokio::test]
async fn eight_joins_with_a_full_length_numbered_label_pass_receipt_check() {
    let mut objects = Objects::new();
    let listener = Listener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let peer = listener.local_addr().unwrap();
    let sessions = Sessions::new(Owner::Host, Preview, false).unwrap();
    let stem = "a".repeat(30);
    let label = format!("{stem}-2");
    for n in 0..readers::SLOTS {
        let (root, _) = edition(&mut objects, "page", &[n as u8]);
        let join = Join {
            link: PublicLink::new(root.clone(), &label, peer).unwrap(),
            requested: None,
        };
        let input = join.encode();
        let (result, ()) = tokio::join!(
            sessions.join(&input, None),
            supply(&listener, &root, &objects)
        );
        let receipt = result.unwrap().unwrap();
        let expected = format!("{stem}-{}", n + 2);
        assert_eq!(reader::check(&join, &receipt[1..]).unwrap().0, expected);
    }
}
