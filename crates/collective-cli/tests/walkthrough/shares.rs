//! Two grants alongside two joined readers. Keep the single-offer visit and
//! the recorded Day 1 tasks separate from this comparison.

use collective_fs::draft::snapshot::Snapshot;
use collective_object::EncodedObject;

use super::*;

const COMMON: &[u8] = b"Same credit\n";
const BLOG: &[u8] = b"Local blog\n";
const NEXT: &[u8] = b"New album\n";
const EXTRA: &[u8] = b"Never approved\n";
const READER_BLOG: &[u8] = b"Reader blog\n";
const READER_PHOTOS: &[u8] = b"Reader album\n";
const UNKNOWN: &str =
    "UNKNOWN: check the owning terminal. Run 'collective status' before retrying.";

fn files(index: &[u8]) -> [(&'static str, &[u8]); 2] {
    [("credit", COMMON), ("index", index)]
}

fn snapshot(index: &[u8]) -> Snapshot {
    build_snapshot(
        &files(index).map(|(path, bytes)| SnapshotEntry::File { path, bytes }),
        SnapshotLimits {
            max_entries: 2,
            max_content_bytes: (COMMON.len() + index.len()) as u64,
        },
        FormatPolicy::AllowDraft,
    )
    .unwrap()
}

struct Offer {
    link: String,
    address: SocketAddr,
    tree: Snapshot,
}

impl Offer {
    fn check(name: &str, index: &[u8], link: String) -> Self {
        let (root, address) = named_publication(name, &link);
        let tree = snapshot(index);
        assert_eq!(&root, tree.root().cid());
        Self {
            link,
            address,
            tree,
        }
    }

    fn root(&self) -> &EncodedObject {
        self.tree.objects().last().unwrap()
    }

    fn object(&self, cid: &Cid) -> &EncodedObject {
        self.tree.objects().iter().find(|o| o.cid() == cid).unwrap()
    }

    fn file(&self, path: &str) -> &EncodedObject {
        self.object(&child(self.root().cid(), self.root().raw_bytes(), path))
    }

    fn deny_except_credit(&self, other: &Snapshot) {
        let credit = self.file("credit").cid();
        for object in other.objects() {
            if object.cid() != credit {
                peer::assert_not_held(self.address, object.cid());
            }
        }
    }

    fn verify(&self, visitor: &mut Account<'_>, index: &[u8]) {
        for (path, bytes) in files(index) {
            visitor.run(&["open", &self.link, path]).verified(
                path,
                self.root().cid(),
                bytes,
                DIRECT,
                "Standalone, one read",
            );
        }
    }

    fn attach(account: &mut Account<'_>, attached: bool, name: &str, index: &[u8]) -> Self {
        let (mut client, review) = account.review_files(name, &files(index));
        let owner = if attached {
            "foreground host"
        } else {
            "first share terminal"
        };
        assert!(review.contains(&format!("collective unshare {name}' or the {owner} exits?")));
        assert!(review.contains("Closing this tab will NOT stop sharing."));
        account.enter(&mut client, "y");
        let (out, notice) = client.finish();
        assert_eq!(
            notice,
            format!("Serving {name}. No live updates. To withdraw: collective unshare {name}\n")
        );
        let offer = Self::check(name, index, out.strip_suffix('\n').unwrap().into());
        assert!(review.contains(&format!("Root: {}\n", offer.root().cid())));
        offer
    }
}

fn two_offers(
    account: &mut Account<'_>,
    host: Option<Running>,
    image: &[u8],
) -> (Running, Offer, Offer) {
    let attached = host.is_some();
    // Withdraw the first offer first: its standalone terminal must stay alive.
    let Share { owner, link, .. } = account.share("photos", &files(image), host);
    let photos = Offer::check("photos", image, link);
    let blog = Offer::attach(account, attached, "blog", BLOG);
    assert_ne!(photos.address, blog.address);
    assert_eq!(peer::network_sockets(owner.child.id()), 2);
    (owner, blog, photos)
}

fn inventory(account: &mut Account<'_>, attached: bool, blog: &Offer, photos: &Offer) {
    let owner = if attached {
        "foreground host"
    } else {
        "first share terminal"
    };
    assert_eq!(
        account.run(&["ls"]).finish(),
        ("blog\nphotos\n".into(), String::new())
    );
    let (status, details) = account.run(&["status", "--verbose"]).finish();
    assert_eq!(
        account.run(&["status"]).finish(),
        (status.clone(), String::new())
    );
    for field in [
        "Readers: 2 joined",
        "Peer listeners: 2 (anyone on this machine)",
        "Donated: 0 B",
        "Offline copies: none | Announcing: no",
    ] {
        assert!(status.contains(field), "{status}");
    }
    let mut listing = String::new();
    let mut distinct = std::collections::BTreeMap::new();
    for (name, offer) in [("blog", blog), ("photos", photos)] {
        let root = offer.root().cid();
        assert!(status.contains(&format!("Snapshot: {name} at {root}")));
        listing.push_str(&format!(
            "{name}  directory {root}  anyone on this machine  {owner} until withdrawn or exit (also a joined reader; use 'collective link --share {name}')\n"
        ));
        assert!(details.contains(&format!("Peer listener: {} | {name}:", offer.address)));
        for object in offer.tree.objects() {
            distinct.insert(object.cid(), object.raw_bytes().len());
        }
        account
            .run(&["link", name])
            .fails(1, "Use 'collective link --share <name>'");
        assert_eq!(
            account.run(&["link", "--share", name]).finish(),
            (format!("{}\n", offer.link), String::new())
        );
    }
    assert_eq!(account.run(&["shares"]).finish(), (listing, String::new()));
    let used = distinct.values().sum::<usize>();
    assert!(details.contains(&format!("Serving store: {used} B /")));
    assert!(details.contains("Share slots: 2/4 occupied (2 active, 0 pending, 0 draining)"));
    account
        .run(&["unshare"])
        .fails(1, "Name one share. Check 'collective shares'");
}

fn reject_third_offer(account: &mut Account<'_>, owner: &Running) {
    let before = account.run(&["status", "--verbose"]).finish();
    let listing = account.run(&["shares"]).finish();
    let (mut decline, _) = account.review_files("extra", &files(EXTRA));
    account.enter(&mut decline, "n");
    decline.fails(1, "Sharing declined. Nothing shared by this request.");
    assert_eq!(account.run(&["status", "--verbose"]).finish(), before);

    let (pending, _) = account.review_files("extra", &files(EXTRA));
    assert_eq!(account.run(&["shares"]).finish(), listing);
    assert!(
        account
            .run(&["status", "--verbose"])
            .finish()
            .1
            .contains("3/4 occupied (2 active, 1 pending, 0 draining)")
    );
    assert_eq!(peer::network_sockets(owner.child.id()), 2);
    account
        .run(&["link", "--share", "extra"])
        .fails(1, "No active share. Run collective shares.");
    let (cancelled, err) = account.run(&["unshare", "extra"]).finish();
    assert!(
        err.is_empty()
            && cancelled.starts_with("Pending share cancelled. No permission granted.\n")
    );
    assert!(cancelled.contains("Still serving 2 snapshots"));
    pending.fails(1, UNKNOWN);
    assert_eq!(account.run(&["status", "--verbose"]).finish(), before);

    account.run(&["share", "--as", "extra", "missing"]).fails(
        1,
        "nothing shared by this request. Check entries, permissions and size.",
    );
    assert_eq!(account.run(&["status", "--verbose"]).finish(), before);
    assert_eq!(peer::network_sockets(owner.child.id()), 2);
}

fn withdraw(account: &mut Account<'_>, name: &str) -> String {
    let (out, err) = account.run(&["unshare", name]).finish();
    assert!(err.is_empty());
    assert!(out.starts_with(&format!("Stopped sharing {name}. Bytes already sent cannot be recalled. Others may still have copies.\n")));
    out
}

fn withdraw_during_delivery(
    account: &mut Account<'_>,
    visitor: &mut Account<'_>,
    attached: bool,
    owner: &mut Running,
    blog: &Offer,
    photos: &Offer,
) -> Offer {
    let mut old = peer::connect(photos.address);
    let mut survivor = peer::connect(blog.address);
    peer::read_object(&mut old, photos.root());
    peer::read_object(&mut old, photos.file("credit"));
    peer::read_object(&mut survivor, blog.root());
    owner.expect_reads(3);

    let index = photos.file("index");
    let file = File::decode(
        &index.public_ref(),
        index.raw_bytes(),
        FormatPolicy::AllowDraft,
    )
    .unwrap();
    let [first, last] = file.parts() else {
        panic!("expected two album data parts");
    };
    let parts = [first, last].map(|part| photos.object(part.child.cid()));
    let stalled = peer::stall_writes(owner, photos.address, photos.root().cid(), parts);
    peer::read_object(&mut survivor, blog.file("index"));
    assert!(peer::overloaded(photos.address, photos.root().cid()));
    let notice = withdraw(account, "photos");
    assert!(
        notice.contains("Readers: 2 joined (blog, photos)")
            && notice.contains("collective unshare blog.")
    );
    peer::assert_closed(photos.address);
    // Only the blog listener and its already established connection remain.
    assert_eq!(peer::network_sockets(owner.child.id()), 2);
    visitor
        .run(&["open", &photos.link, "index"])
        .fails(4, "unreachable. Ask for a fresh link");
    account
        .run(&["link", "--share", "photos"])
        .fails(1, "No active share");
    account
        .run(&["unshare", "photos"])
        .fails(1, "Nothing changed.");
    peer::read_object(&mut survivor, blog.file("credit"));
    blog.verify(visitor, BLOG);

    let replacement = Offer::attach(account, attached, "photos", NEXT);
    assert_ne!(replacement.root().cid(), photos.root().cid());
    // Even a CID still independently offered by *both* grants cannot be
    // requested over a connection made under the old approval.
    peer::try_late(
        old,
        &peer::get(replacement.file("credit").cid(), "keep-alive"),
    );
    for read in stalled {
        read.drain_after_withdrawal();
    }
    replacement.deny_except_credit(&photos.tree);
    blog.deny_except_credit(&photos.tree);
    replacement.verify(visitor, NEXT);
    replacement
}

#[test]
fn two_readers_and_two_shares_keep_separate_permissions_in_both_modes() {
    let mut image = vec![0xab; 2 * MAX_DATA_BYTES - 1];
    image[MAX_DATA_BYTES..].fill(0xcd);
    for attached in [false, true] {
        let mut writer = Account::new("wb");
        writer.install();
        let mut remote_blog = writer.share("blog", &files(READER_BLOG), None);
        let mut artist = Account::new("wp");
        artist.install();
        let mut remote_photos = artist.share("photos", &files(READER_PHOTOS), None);
        let blog_peer = peer::Observer::bind();
        let photos_peer = peer::Observer::bind();
        let mut account = Account::new("wa");
        account.install();
        let mut visitor = Account::new("wv");
        visitor.install();
        let host = attached.then(|| account.host());
        let mode = if attached {
            "Attached to host"
        } else {
            "Standalone reader"
        };
        let mut prompt = None;
        let mut cached = Vec::new();
        let mut cache_bytes = 0;
        let sources = [
            ("blog", &remote_blog, &blog_peer, READER_BLOG),
            ("photos", &remote_photos, &photos_peer, READER_PHOTOS),
        ];
        for (name, source, route, bytes) in sources {
            Offer::check(name, bytes, source.link.clone()).verify(&mut visitor, bytes);
            let (directory, notice) =
                account.join_observed(attached, &mut prompt, name, &source.link, route);
            assert!(notice.contains("No listener. Sharing nothing."));
            assert_eq!(route.take_requests(), 1);
            let page = child(&source.root, &directory, "index");
            let path = format!("{name}/index");
            let read = account.run(&["open", &path]);
            cache_bytes += directory.len() + route.forward(source.address, &page).len();
            read.verified(&path, &source.root, bytes, DIRECT, mode);
            assert_eq!(route.take_requests(), 1);
            cached.extend([source.root.clone(), page]);
        }
        let reader_owner = host.as_ref().or(prompt.as_ref()).unwrap();
        assert_eq!(peer::network_sockets(reader_owner.child.id()), 0);
        let (status, details) = account.run(&["status", "--verbose"]).finish();
        assert!(status.contains("Serving: nothing") && status.contains("Donated: 0 B"));
        assert!(details.contains(&format!("Cache: {cache_bytes} B used /")));
        for (name, source, _, _) in sources {
            assert!(status.contains(&format!(
                "Joined {name} at {} (root verified).",
                source.root
            )));
        }
        let (mut owner, blog, photos) = two_offers(&mut account, host, &image);
        inventory(&mut account, attached, &blog, &photos);
        reject_third_offer(&mut account, &owner);
        let observed = blog_peer.link(&remote_blog.root);
        let (_, second_peer) = published_link(&photos_peer.link(&remote_photos.root));
        for input in [
            observed.replace("://public/", "://envelope/"),
            observed.replace("://public/", "://collection/"),
            format!("{observed}&net=tor"),
            format!("{observed}&peer={second_peer}"),
        ] {
            account
                .run(&["open", &input, "index"])
                .fails(2, "No connection attempted.");
        }
        account
            .run(&["share", &observed])
            .fails(2, "No connection attempted.");
        assert_eq!(
            (blog_peer.take_requests(), photos_peer.take_requests()),
            (0, 0)
        );
        let log = String::from_utf8(read_available(&mut owner.stderr)).unwrap();
        assert!(!log.lines().any(|line| line.starts_with("Peer ")), "{log}");

        photos.verify(&mut visitor, &image);
        blog.verify(&mut visitor, BLOG);
        let extra = snapshot(EXTRA);
        assert_eq!(blog.file("credit").cid(), photos.file("credit").cid());
        for (offer, other) in [(&blog, &photos), (&photos, &blog)] {
            for cid in &cached {
                peer::assert_not_held(offer.address, cid);
            }
            offer.deny_except_credit(&other.tree);
            offer.deny_except_credit(&extra);
        }
        // Each one-shot visit fetches the root again for its second file.
        owner.expect_reads(blog.tree.objects().len() + photos.tree.objects().len() + 2);
        let replacement = withdraw_during_delivery(
            &mut account,
            &mut visitor,
            attached,
            &mut owner,
            &blog,
            &photos,
        );
        inventory(&mut account, attached, &blog, &replacement);
        for (name, source, route, bytes) in sources {
            let path = format!("{name}/index");
            account
                .run(&["open", &path])
                .verified(&path, &source.root, bytes, CACHE, mode);
            assert_eq!(route.take_requests(), 0);
        }

        // A pending reader cannot take even identical bytes from the serving
        // store. Deliver the correct reply too late, after leaving that reader.
        let credit = blog.file("credit");
        let reading = account.run(&["open", "photos/credit"]);
        let late = photos_peer.expect_get(credit.cid());
        let (left, err) = account.run(&["leave", "photos"]).finish();
        assert!(err.is_empty() && left.starts_with("Left photos. Reader closed."));
        assert!(
            left.contains("Readers: 1 joined (blog)") && left.contains("Still serving 2 snapshots")
        );
        reading.fails(1, "Not joined. Check 'collective ls'");
        peer::late_reply(late, credit.raw_bytes());
        assert_eq!(photos_peer.take_requests(), 1);
        let read = account.run(&["open", "blog/credit"]);
        blog_peer.forward(remote_blog.address, credit.cid());
        read.verified("blog/credit", &remote_blog.root, COMMON, DIRECT, mode);
        assert_eq!(blog_peer.take_requests(), 1);
        assert_eq!(
            account.run(&["link", "photos"]).finish(),
            (format!("{}\n", replacement.link), String::new())
        );
        account
            .run(&["open", "photos/index"])
            .fails(1, "Not joined");
        replacement.verify(&mut visitor, NEXT);
        for cid in &cached {
            peer::assert_not_held(replacement.address, cid);
            peer::assert_not_held(blog.address, cid);
        }
        assert!(withdraw(&mut account, "photos").contains("Still serving 1 snapshot"));
        peer::assert_closed(replacement.address);
        blog.verify(&mut visitor, BLOG);
        assert!(withdraw(&mut account, "blog").contains("Sharing nothing."));
        peer::assert_closed(blog.address);
        let (status, details) = account.run(&["status", "--verbose"]).finish();
        assert!(status.contains("Peer listener: none | Serving: nothing"));
        assert!(status.contains("Donated: 0 B") && details.contains("Serving store: 0 B"));
        assert_eq!(
            peer::network_sockets(prompt.as_ref().unwrap_or(&owner).child.id()),
            0
        );
        account.run(&["open", "blog/index"]).verified(
            "blog/index",
            &remote_blog.root,
            READER_BLOG,
            CACHE,
            mode,
        );
        if let Some(reader) = prompt {
            assert!(owner.finish().0.is_empty());
            account.stop_command();
            assert!(reader.finish().0.is_empty());
            account.released_roles(&["reader", "share"]);
        } else {
            account.stop_command();
            assert!(owner.finish().0.is_empty());
            account.released("host");
        }
        account.stopped();
        assert_entries(&visitor.home, &["collective"]);
        assert_entries(
            &account.home,
            &["blog", "c", "collective", "extra", "photos"],
        );
        for (name, index) in [("blog", BLOG), ("photos", NEXT), ("extra", EXTRA)] {
            let folder = account.home.join(name);
            assert_entries(&folder, &["credit", "index"]);
            for (file, original) in files(index) {
                assert_eq!(fs::read(folder.join(file)).unwrap(), original);
            }
        }
        assert_eq!(
            (blog_peer.take_requests(), photos_peer.take_requests()),
            (0, 0)
        );
        // Four one-shot requests per source plus the observed joined reads.
        remote_blog.owner.expect_reads(4 + 3);
        remote_photos.owner.expect_reads(4 + 2);
        writer.stop("share", remote_blog.owner);
        artist.stop("share", remote_photos.owner);
    }
}

enum End {
    Hangup,
    Stop,
    Crash,
}

#[test]
fn losing_or_stopping_the_owner_ends_both_grants_without_restoring_consent() {
    for attached in [false, true] {
        for end in [End::Hangup, End::Stop, End::Crash] {
            let mut account = Account::new("we");
            account.install();
            let host = attached.then(|| account.host());
            let (owner, blog, photos) = two_offers(&mut account, host, b"Local album\n");
            let mut prompt = None;
            let route = peer::Observer::bind();
            let connections = [("blog", &blog), ("photos", &photos)].map(|(name, offer)| {
                account.join_observed(attached, &mut prompt, name, &offer.link, &route);
                assert_eq!(route.take_requests(), 1);
                let mut stream = peer::connect(offer.address);
                peer::read_object(&mut stream, offer.root());
                (stream, offer.address)
            });
            let mut pending = account.run(&["share", "--as", "extra", "blog"]);
            read_through(&mut pending.stderr, "[y/N] ");
            match end {
                End::Hangup => {
                    kill_process(Pid::from_child(&owner.child), Signal::HUP).unwrap();
                    let (out, log) = owner.finish_with(130);
                    assert!(out.is_empty() && log.contains("Interrupted."));
                }
                End::Stop => {
                    account.stop_command();
                    assert!(owner.finish().0.is_empty());
                }
                End::Crash => owner.crash(),
            }
            pending.fails(1, UNKNOWN);
            for (stream, address) in connections {
                peer::expect_no_reply(stream);
                peer::assert_closed(address);
            }
            if let End::Hangup = end
                && let Some(reader) = &prompt
            {
                let (status, _) = account.run(&["status"]).finish();
                assert!(
                    status.contains("Readers: 2 joined") && status.contains("Serving: nothing")
                );
                assert_eq!(
                    account.run(&["ls", "blog"]).finish(),
                    ("credit\nindex\n".into(), format!("{CACHE}\n"))
                );
                let cold = account.run(&["open", "photos/index"]);
                route.unavailable(photos.address, photos.file("index").cid());
                cold.fails(4, "unreachable. Ask for a fresh link");
                assert_eq!(route.take_requests(), 1);
                account.private_socket("reader");
                assert_eq!(peer::network_sockets(reader.child.id()), 0);
                account.stop_command();
            }
            if let End::Crash = end {
                for args in [
                    &["status"][..],
                    &["shares"],
                    &["link", "--share", "blog"],
                    &["unshare", "photos"],
                    &["host"],
                    &["stop"],
                ] {
                    account.run(args).fails(1, UNKNOWN);
                    account.private_socket(if attached { "host" } else { "share" });
                }
                assert_eq!(
                    account.run(&["stop", "--recover-stale"]).finish(),
                    (STOPPED.into(), String::new())
                );
            }
            if let Some(reader) = prompt {
                assert!(reader.finish().0.is_empty());
                account.released_roles(&["reader", "share"]);
            } else {
                account.released("host");
            }
            account.stopped();
            let restart = account.host();
            assert_eq!(
                account.run(&["shares"]).finish(),
                (
                    String::new(),
                    "No active shares. Check 'collective status'.\n".into()
                )
            );
            for name in ["blog", "photos", "extra"] {
                account
                    .run(&["link", "--share", name])
                    .fails(1, "No active share");
            }
            account.run(&["open", "blog/index"]).fails(1, "Not joined");
            account.stop_command();
            assert!(restart.finish().0.is_empty());
            route.expect_no_dials();
            if attached {
                account.released("host");
            } else {
                account.released_roles(&["host", "reader", "share"]);
            }
        }
    }
}
