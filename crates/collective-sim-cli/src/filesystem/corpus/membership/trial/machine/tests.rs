use super::*;
use driver::navigation::logarithmic;
use resources::{Growth, RSS_LIMIT, TIME_LIMIT, field};

#[test]
fn pairs_alternate_and_unsupported_operations_never_get_zero_timings() {
    let a: Vec<_> = order(8, 0).collect();
    let b: Vec<_> = order(8, 1).collect();
    assert_eq!(a, [Arm::Eight, Arm::Catalog]);
    assert_eq!(b, [Arm::Catalog, Arm::Eight]);
    assert_eq!(order(9, 0).collect::<Vec<_>>(), [Arm::Catalog]);
    assert!(report::supported(Arm::Eight, 9, "open_warm").is_some());
    for key in ["detail_stalled", "first_128", "root_miss_cold"] {
        assert!(report::supported(Arm::Eight, 8, key).is_some());
        assert!(report::supported(Arm::Catalog, 8, key).is_none());
    }
    let censored = report::spread(&[1; 18], 20);
    assert_eq!(field(&censored, "p95").unwrap(), &Json::Null);
    let exact = report::spread(&(1..=19).collect::<Vec<_>>(), 20);
    assert_eq!(field(&exact, "p95").unwrap(), &Json::uint(19));
    let mut s = run::Sample::new(Arm::Catalog, 1000, Limits::default());
    s.time("open_cold", 9).unwrap();
    assert!(s.time("open_cold", 1).is_err());
}

#[test]
fn wrong_root_partial_delivery_and_linear_scans_fail_the_oracle() {
    let pop = Population::new(2, Draw::default()).unwrap();
    let town = pop.member(0).unwrap();
    let step = operations::page(&town, &[]);
    let receipt = format!("verified {} 5", town.root);
    driver::check_output(&step, &receipt, b"1890\n").unwrap();
    assert!(driver::check_output(&step, &receipt, b"1890").is_err());
    let wrong = format!("verified {} 5", pop.member(1).unwrap().root);
    assert!(driver::check_output(&step, &wrong, b"1890\n").is_err());
    let absent = operations::step("open", "town/no", "absent");
    assert!(driver::check_output(&absent, "absent", b"prefix").is_err());
    assert!(logarithmic(10_000, 15));
    assert!(!logarithmic(10_000, 0));
    assert!(!logarithmic(10_000, 10_000));
}

#[test]
fn missing_live_heap_cannot_be_replaced_by_resident_or_catalog_charges() {
    let mut growth = Growth {
        live: None,
        resident: Some(40_960_000),
        startup: 4096,
        count: 10_000,
    };
    let verdict = |g: &Growth, metric| {
        field(field(&g.json(), metric).unwrap(), "within_limit")
            .unwrap()
            .clone()
    };
    assert_eq!(verdict(&growth, "live_excluding_raw"), Json::Null);
    assert_eq!(verdict(&growth, "resident_including_raw"), Json::Bool(true));
    growth.live = Some(20_480_001);
    assert_eq!(verdict(&growth, "live_excluding_raw"), Json::Bool(false));
    growth.count = 9_999;
    assert_eq!(verdict(&growth, "resident_including_raw"), Json::Null);
    assert_eq!(run::bound(TIME_LIMIT, 0), Some("time_limit"));
    assert_eq!(run::bound(Duration::ZERO, RSS_LIMIT), Some("rss_limit"));
}

#[test]
fn incomplete_or_mixed_control_frames_never_deliver_a_result() {
    use std::io::Write;
    use std::os::unix::net::UnixStream;

    for bytes in [
        &b"\x00\x05open"[..],
        b"\x00\x02okextra",
        b"\x40\x01",
        b"\x00\x01\xff",
    ] {
        let (mut owner, stream) = UnixStream::pair().unwrap();
        owner.write_all(bytes).unwrap();
        drop(owner);
        assert!(
            process::Exchange {
                stream,
                start: Instant::now()
            }
            .finish()
            .is_err()
        );
    }
}

#[test]
fn late_reply_accepts_closed_or_reset_peer_and_rejects_extra_bytes_or_timeout() {
    use std::io::Write;
    use std::net::{Ipv4Addr, TcpListener, TcpStream};
    use std::os::fd::AsFd;

    use nix::poll::{PollFd, PollFlags, poll};

    let pair = |timeout: Duration| -> (TcpStream, TcpStream) {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        let addr = listener.local_addr().unwrap();
        let client = TcpStream::connect(addr).unwrap();
        let (server, _) = listener.accept().unwrap();
        server.set_read_timeout(Some(timeout)).unwrap();
        server.set_write_timeout(Some(timeout)).unwrap();
        (client, server)
    };

    // 1. Standard cancelled() -> late() sequence on a peer-closed loopback socket.
    let (client, server) = pair(Duration::from_secs(2));
    drop(client);
    let mut reply = wire::Reply::from_stream(server);
    let mut read_traffic = wire::Traffic::default();
    let mut late_traffic = wire::Traffic::default();
    reply.cancelled(&mut read_traffic).unwrap();
    reply.late(b"late-body", &mut late_traffic).unwrap();

    // 2. cancelled() -> late() after loopback TCP RST has definitely arrived.
    let (client, server) = pair(Duration::from_secs(2));
    drop(client);
    let mut probe = server.try_clone().unwrap();
    let mut reply = wire::Reply::from_stream(server);
    reply.cancelled(&mut wire::Traffic::default()).unwrap();
    let _ = probe.write_all(b"x");
    let mut fds = [PollFd::new(
        probe.as_fd(),
        PollFlags::POLLERR | PollFlags::POLLHUP,
    )];
    let _ = poll(&mut fds, 200_u16);
    reply
        .late(b"after-rst", &mut wire::Traffic::default())
        .unwrap();

    // 3. Large late write on a peer-closed loopback socket (provokes RST on macOS too).
    let (client, server) = pair(Duration::from_secs(2));
    drop(client);
    let mut reply = wire::Reply::from_stream(server);
    reply.cancelled(&mut wire::Traffic::default()).unwrap();
    reply
        .late(&vec![b'x'; 256 * 1024], &mut wire::Traffic::default())
        .unwrap();

    // 4. Peer still open and sends extra bytes: late() must still fail.
    let (mut client, server) = pair(Duration::from_secs(2));
    client.write_all(b"!").unwrap();
    let reply = wire::Reply::from_stream(server);
    assert!(reply.late(b"extra", &mut wire::Traffic::default()).is_err());
    drop(client);

    // 5. Peer still open and silent: read timeout is not a peer-close error and must fail.
    let (_client, server) = pair(Duration::from_millis(20));
    let reply = wire::Reply::from_stream(server);
    assert!(reply.late(b"open", &mut wire::Traffic::default()).is_err());
}

#[test]
fn markdown_cpu_p50_is_censored_consistently_with_json_on_partial_failures() {
    let seeds = [1, 2, 3];
    let make_trial = |seed: u64, failed: bool| {
        let mut s = run::Sample::new(Arm::Catalog, seed, Limits::default());
        if failed {
            s.failure = Some("boom".into());
        } else {
            s.snapshots
                .insert("after_leave", resources::Snapshot::for_test(4096, 1234));
        }
        s
    };

    // 1 of 3 completed (< 50%): CPU p50 must be censored in both JSON and Markdown.
    let trials_censored = vec![
        make_trial(1, false),
        make_trial(2, true),
        make_trial(3, true),
    ];
    let mut md_censored = String::new();
    let json_censored =
        report::summarize(Mode::Host, 9, &seeds, &trials_censored, &mut md_censored).unwrap();
    let cpu_json = field(
        field(field(&json_censored, "resources").unwrap(), "catalog").unwrap(),
        "owner_cpu_us",
    )
    .unwrap();
    assert_eq!(field(cpu_json, "p50").unwrap(), &Json::Null);
    let cols: Vec<_> = md_censored.trim().split('|').map(str::trim).collect();
    assert_eq!(cols[10], "-");

    // 2 of 3 completed (>= 50%): CPU p50 must be reported in both JSON and Markdown.
    let trials_ok = vec![
        make_trial(1, false),
        make_trial(2, false),
        make_trial(3, true),
    ];
    let mut md_ok = String::new();
    let json_ok = report::summarize(Mode::Host, 9, &seeds, &trials_ok, &mut md_ok).unwrap();
    let cpu_json = field(
        field(field(&json_ok, "resources").unwrap(), "catalog").unwrap(),
        "owner_cpu_us",
    )
    .unwrap();
    assert_eq!(field(cpu_json, "p50").unwrap(), &Json::uint(1234));
    let cols: Vec<_> = md_ok.trim().split('|').map(str::trim).collect();
    assert_eq!(cols[10], "1234");
}

#[test]
#[ignore = "set SCM_TRIAL_OWNER to the release membership-trial binary; no timing assertion"]
fn ten_thousand_real_joins_and_drains() {
    let owner = PathBuf::from(std::env::var_os("SCM_TRIAL_OWNER").expect("set SCM_TRIAL_OWNER"))
        .canonicalize()
        .unwrap();
    let args = Args {
        mode: "smoke".into(),
        owner,
        probe: None,
        hardware: "test".into(),
        rustc: "test".into(),
        output: PathBuf::new(),
    };
    let work = Fixture::new(10_000, &[1000]).unwrap();
    let case = Case {
        args: &args,
        work: &work,
        mode: Mode::Host,
        arm: Arm::Catalog,
        seed: 1000,
    };
    let trial = run::trial(case, Limits::default()).unwrap();
    assert_eq!(trial.failure, None);
    assert_eq!(trial.verified, 10_000);
    assert_eq!(trial.traffic["population"].requests, 10_000);
    assert_eq!(trial.traffic["idle"].requests, 0);
    assert!(trial.times.contains_key("shutdown_active"));
    assert!(trial.snapshots.contains_key("after_leave"));
}
