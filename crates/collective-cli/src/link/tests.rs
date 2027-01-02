use super::{LinkError, MAX_ALIAS_BYTES, PublicLink};
use collective_object::{Cid, CidVersion, HashAlgorithm};
use std::net::{Ipv6Addr, SocketAddr, SocketAddrV6};

const PEER: &str = "127.0.0.1:49152";

fn link_text(root: &str, name: &str, peer: &str) -> String {
    format!("collective://public/{root}?draft=1&name={name}&peer={peer}")
}

#[test]
fn publisher_and_reader_round_trip_the_full_root_and_one_peer() {
    for (root, address) in [
        (Cid::from_draft_sha256(b"town"), PEER),
        (Cid::from_draft_sha512(b"county"), "[::1]:65535"),
    ] {
        let peer = address.parse().unwrap();
        let published = PublicLink::new(root.clone(), "Town_1", peer).unwrap();
        let text = published.to_string();
        assert_eq!(text, link_text(&root.to_text(), "Town_1", address));

        let parsed = text.parse::<PublicLink>().unwrap();
        assert_eq!(parsed.root(), &root);
        assert_eq!(parsed.peer(), peer);
        assert_eq!(parsed.available_alias(&[]), "Town_1");
        assert_eq!(parsed.to_string(), text);
    }
}

#[test]
fn collisions_change_only_the_local_suggestion() {
    let root = Cid::from_draft_sha256(b"new edition");
    let text = link_text(&root.to_text(), "town", PEER);
    let link = text.parse::<PublicLink>().unwrap();
    assert_eq!(link.available_alias(&["Town"]), "town-2");
    assert_eq!(
        link.available_alias(&["town-4", "town-2", "town"]),
        "town-3"
    );
    assert_eq!(
        link.available_alias(&["town", "TOWN-2", "town-4"]),
        "town-3"
    );
    assert_eq!(link.to_string(), text);
    assert!(link.root().verify_raw_bytes(b"old edition").is_err());
    link.root().verify_raw_bytes(b"new edition").unwrap();

    let longest = "x".repeat(MAX_ALIAS_BYTES);
    let link = PublicLink::new(root, &longest, PEER.parse().unwrap()).unwrap();
    let alias = link.available_alias(&[&longest]);
    assert_eq!(alias, format!("{}-2", "x".repeat(MAX_ALIAS_BYTES - 2)));
}

#[test]
fn full_length_numbered_label_reaches_slots_plus_one_across_eight_slots() {
    let root = Cid::from_draft_sha256(b"numbered");
    let stem = "a".repeat(MAX_ALIAS_BYTES - 2);
    for ending in [2, 8] {
        let name = format!("{stem}-{ending}");
        let link = PublicLink::new(root.clone(), &name, PEER.parse().unwrap()).unwrap();
        let mut occupied = Vec::new();
        for _ in 0..8 {
            let refs: Vec<_> = occupied.iter().map(String::as_str).collect();
            let alias = link.available_alias(&refs);
            #[cfg(any(target_os = "linux", target_os = "macos"))]
            assert!(link.allows_alias(&alias, 8));
            occupied.push(alias);
        }
        assert_eq!(occupied.first().unwrap(), &name);
        assert_eq!(occupied.last().unwrap(), &format!("{stem}-9"));
        #[cfg(any(target_os = "linux", target_os = "macos"))]
        {
            assert!(!link.allows_alias(&format!("{}-10", &stem[..MAX_ALIAS_BYTES - 3]), 8));
            assert!(!link.allows_alias("other", 8));
        }
    }
}

#[test]
fn unsafe_aliases_are_neither_published_nor_accepted() {
    let root = Cid::from_draft_sha256(b"town");
    let peer = PEER.parse().unwrap();
    for name in [
        "",
        ".",
        "..",
        "../town",
        "/town",
        "town/page",
        "a\\b",
        "C:town",
        "-h",
        "a.",
        "a b",
        "a+b",
        "a\0b",
        "a\nb",
        "a\u{1b}[2J",
        "town\u{202e}",
        "con",
        "PRN",
        "Aux",
        "nul",
        "com0",
        "LPT9",
        "%2e%2e",
        "a%2Fb",
        "a%255cb",
        "a%26net%3Dtor",
        "a&key=b",
        &"x".repeat(MAX_ALIAS_BYTES + 1),
    ] {
        assert!(PublicLink::new(root.clone(), name, peer).is_err());
        assert!(
            link_text(&root.to_text(), name, PEER)
                .parse::<PublicLink>()
                .is_err()
        );
    }
}

#[test]
fn a_root_must_be_a_single_canonical_verifiable_draft_cid() {
    let root = Cid::from_draft_sha256(b"town").to_text();
    for invalid in [
        "",
        "town",
        "81810100",
        &root.to_uppercase(),
        &root[2..],
        &format!("{root}00"),
        &format!("{root}/page"),
        &format!("{root}%2f.."),
        &format!("%38{}", &root[1..]),
    ] {
        assert!(
            link_text(invalid, "town", PEER)
                .parse::<PublicLink>()
                .is_err()
        );
    }
    for (version, hash) in [
        (CidVersion::V1, HashAlgorithm::DRAFT_SHA256),
        (CidVersion::DRAFT_V1, HashAlgorithm::SHA256),
        (CidVersion::from_u8(0xf1), HashAlgorithm::from_u8(0xf2)),
        (CidVersion::DRAFT_V1, HashAlgorithm::from_u8(0x82)),
    ] {
        let cid = Cid::from_parts(version, hash, &[0; 32]).unwrap();
        let text = link_text(&cid.to_text(), "town", PEER);
        assert_eq!(text.parse::<PublicLink>(), Err(LinkError::UnsupportedCid));
        assert_eq!(
            PublicLink::new(cid, "town", PEER.parse().unwrap()),
            Err(LinkError::UnsupportedCid)
        );
    }
}

#[test]
fn durable_cids_cannot_be_published_or_opened_as_preview_links() {
    let text = include_str!("../../../../spec/vectors/public-object-v1/valid/leaf-cid-text.bin");
    let root = Cid::from_text(text).unwrap();
    assert_eq!(
        PublicLink::new(root, "town", PEER.parse().unwrap()),
        Err(LinkError::UnsupportedCid)
    );
    assert_eq!(
        link_text(text, "town", PEER).parse::<PublicLink>(),
        Err(LinkError::UnsupportedCid)
    );
}

#[test]
fn only_exact_numeric_loopback_sockets_with_a_usable_port_are_hints() {
    let root = Cid::from_draft_sha256(b"town");
    for peer in [
        "",
        "127.0.0.1",
        "127.0.0.1:0",
        "127.0.0.1:65536",
        "127.0.0.1:01",
        "127.0.0.1:+1",
        "127.0.0.2:1",
        "0.0.0.0:1",
        "192.0.2.1:1",
        "localhost:1",
        "archive.onion:1",
        "127.1:1",
        "2130706433:1",
        "127%2E0.0.1:1",
        "[::1]:0",
        "[::]:1",
        "[::ffff:127.0.0.1]:1",
        "[0:0:0:0:0:0:0:1]:1",
        "[::1%0]:1",
        "[::1%2]:1",
        "127.0.0.1:1@host:1",
        "127.0.0.1:1,192.0.2.1:1",
        "127.0.0.1:1&peer=192.0.2.1:1",
    ] {
        assert!(
            link_text(&root.to_text(), "town", peer)
                .parse::<PublicLink>()
                .is_err()
        );
    }
    for peer in [
        "127.0.0.1:0".parse().unwrap(),
        "127.0.0.2:1".parse().unwrap(),
        "[::ffff:127.0.0.1]:1".parse().unwrap(),
        SocketAddr::V6(SocketAddrV6::new(Ipv6Addr::LOCALHOST, 1, 1, 0)),
    ] {
        assert!(PublicLink::new(root.clone(), "town", peer).is_err());
    }
}

#[test]
fn the_entire_link_must_match_the_preview_grammar() {
    let text = link_text(&Cid::from_draft_sha256(b"town").to_text(), "town", PEER);
    for (field, replacement) in [
        ("collective://", "https://"),
        ("public/", "collection/"),
        ("public/", "envelope/"),
        ("public/", "user@public/"),
        ("public/", "public/../"),
        ("draft=1&", ""),
        ("draft=1", "draft=0"),
        ("draft=1", "draft=1&draft=1"),
        ("draft=1&name=town", "name=town&draft=1"),
        ("name=town&", ""),
        ("name=town", "name=town&name=other"),
        ("peer=", "%70eer="),
        ("peer=", "net=tor&peer="),
        ("peer=", "peer=127.0.0.1:1&peer="),
        (PEER, "127.0.0.1:1&extra=value"),
        (PEER, "127.0.0.1:1&net=tor"),
        (PEER, "127.0.0.1:1%26net%3Dtor"),
        (PEER, "127.0.0.1:1#fragment"),
        (PEER, "127.0.0.1:1\n"),
    ] {
        assert!(
            text.replace(field, replacement)
                .parse::<PublicLink>()
                .is_err()
        );
    }
}

#[test]
fn capabilities_cannot_be_encoded_or_reflected_in_parse_errors() {
    let root = Cid::from_draft_sha256(b"town");
    let marker = "ab".repeat(32);
    let peer = PEER.parse().unwrap();
    let public = PublicLink::new(root.clone(), "town", peer).unwrap();
    assert!(!public.to_string().contains(&marker));
    assert!(PublicLink::new(root.clone(), &marker, peer).is_err());
    for input in [
        format!("{root}:{marker}"),
        link_text(&format!("{root}:{marker}"), "town", PEER),
        format!("{public}&key={marker}"),
        format!("{public}#{marker}"),
        format!("{marker}.collective-grant"),
        format!("{marker}.collective-bundle"),
    ] {
        let error = input.parse::<PublicLink>().unwrap_err();
        assert!(!format!("{error:?}").contains(&marker));
    }
}
