use std::net::Ipv4Addr;
use std::time::{Duration, Instant};

use netem::NetemConfig;
use str0m::media::MediaKind;
use str0m::rtp::NackPolicy;
use str0m::{Rtc, RtcError};

mod common;
use common::{Peer, TestRtc, init_crypto_default, init_log, progress};

fn run_for(l: &mut TestRtc, r: &mut TestRtc, d: Duration) -> Result<(), RtcError> {
    let until = l.duration() + d;
    while l.duration() < until {
        progress(l, r)?;
    }
    Ok(())
}

fn within(rtt: Option<Duration>, lo: u64, hi: u64) -> bool {
    rtt.is_some_and(|t| t >= Duration::from_millis(lo) && t <= Duration::from_millis(hi))
}

/// Both peers know the round trip time of their nominated pair, with no media
/// and no stats enabled, and it follows a change of latency: a receive-only
/// peer can space its NACKs by it.
#[test]
pub fn the_nominated_pair_rtt_is_known_and_follows_the_path() -> Result<(), RtcError> {
    init_log();
    init_crypto_default();

    let mut l = TestRtc::new(Peer::Left);
    let mut r = TestRtc::new(Peer::Right);

    // 40 ms each way: 80 ms round trip.
    l.set_netem(NetemConfig::new().latency(Duration::from_millis(40)));
    r.set_netem(NetemConfig::new().latency(Duration::from_millis(40)));

    l.add_host_candidate((Ipv4Addr::new(1, 1, 1, 1), 1000).into());
    r.add_host_candidate((Ipv4Addr::new(2, 2, 2, 2), 2000).into());

    assert_eq!(l.nominated_pair_rtt(), None);
    assert_eq!(r.nominated_pair_rtt(), None);

    let mut change = l.sdp_api();
    change.add_channel("ch".into());
    let (offer, pending) = change.apply().unwrap();
    let answer = r.sdp_api().accept_offer(offer)?;
    l.sdp_api().accept_answer(pending, answer)?;

    while !(l.is_connected() && r.is_connected()) {
        assert!(l.duration() < Duration::from_secs(5), "no connection");
        progress(&mut l, &mut r)?;
    }

    run_for(&mut l, &mut r, Duration::from_secs(5))?;
    let (lr, rr) = (l.nominated_pair_rtt(), r.nominated_pair_rtt());
    assert!(within(lr, 80, 130), "controlling side: {lr:?}");
    assert!(within(rr, 80, 130), "controlled side: {rr:?}");

    // 100 ms each way: 200 ms round trip, seen by both within a few checks.
    l.set_netem(NetemConfig::new().latency(Duration::from_millis(100)));
    r.set_netem(NetemConfig::new().latency(Duration::from_millis(100)));
    run_for(&mut l, &mut r, Duration::from_secs(10))?;
    let (lr, rr) = (l.nominated_pair_rtt(), r.nominated_pair_rtt());
    assert!(
        within(lr, 200, 250),
        "controlling side after the change: {lr:?}"
    );
    assert!(
        within(rr, 200, 250),
        "controlled side after the change: {rr:?}"
    );

    Ok(())
}

/// The session-wide NACK policy reaches the receive streams there are and the
/// ones created afterwards, so that it can follow the round trip time.
#[test]
pub fn the_nack_policy_reaches_every_receive_stream() {
    let mut rtc = Rtc::builder().build(Instant::now());
    let mut api = rtc.direct_api();
    let mid = "v".into();
    api.declare_media(mid, MediaKind::Video);

    let before = api
        .expect_stream_rx(1.into(), None, mid, None)
        .nack_policy();
    assert_eq!(before, NackPolicy::STR0M);

    let policy = NackPolicy::chrome_like(Duration::from_millis(80));
    api.set_nack_policy(policy);
    let existing = api.stream_rx(&1.into()).map(|s| s.nack_policy());
    assert_eq!(existing, Some(policy));

    let created = api
        .expect_stream_rx(2.into(), None, mid, None)
        .nack_policy();
    assert_eq!(created, policy);
}
