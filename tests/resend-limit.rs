use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use netem::{NetemConfig, Probability, RandomLoss};
use str0m::format::Codec;
use str0m::media::MediaKind;
use str0m::rtp::{RawPacket, ResendLimit, RtpWrite, Ssrc};
use str0m::{Rtc, RtcError};

mod common;
use common::{Peer, connect_l_r_with_rtc, init_crypto_default, init_log, progress};

/// Each packet's sends from L, first and resent, with when: str0m's own
/// receiver NACKs a missing packet every 33 ms, up to 5 times, sooner than
/// a resend can come back over a 120 ms round trip.
fn sends_through_loss(
    limit: Option<ResendLimit>,
    latency: Duration,
) -> Result<BTreeMap<u16, Vec<Duration>>, RtcError> {
    init_log();
    init_crypto_default();

    let now = Instant::now();
    let mut builder = Rtc::builder()
        .set_rtp_mode(true)
        .enable_raw_packets(true)
        .set_resend_limit(limit);
    if let Some(crypto) = Peer::Left.crypto_provider() {
        builder = builder.set_crypto_provider(crypto);
    }
    let mut right = Rtc::builder().set_rtp_mode(true).enable_raw_packets(true);
    if let Some(crypto) = Peer::Right.crypto_provider() {
        right = right.set_crypto_provider(crypto);
    }
    let (mut l, mut r) = connect_l_r_with_rtc(builder.build(now), right.build(now));

    let mid = "vid".into();
    let ssrc_tx: Ssrc = 42.into();
    let ssrc_rtx: Ssrc = 44.into();
    l.direct_api().declare_media(mid, MediaKind::Video);
    l.direct_api()
        .declare_stream_tx(ssrc_tx, Some(ssrc_rtx), mid, None);
    r.direct_api().declare_media(mid, MediaKind::Video);
    r.direct_api()
        .expect_stream_rx(ssrc_tx, Some(ssrc_rtx), mid, None);

    let max = l.last.max(r.last);
    l.last = max;
    r.last = max;

    let params = l.params_vp8();
    assert_eq!(params.spec().codec, Codec::Vp8);
    let pt = params.pt();
    let rtx_pt = params.resend().expect("an RTX payload type");

    let lossy = || {
        NetemConfig::new()
            .latency(latency)
            .loss(RandomLoss::new(Probability::new(0.05)))
            .seed(42)
    };
    r.set_netem(lossy());
    l.set_netem(NetemConfig::new().latency(latency).seed(7));

    let num_packets: usize = 1000;
    for index in 0..num_packets {
        let wallclock = l.start + l.duration();
        let mut direct = l.direct_api();
        let stream = direct.stream_tx(&ssrc_tx).unwrap();
        let time = (index * 1000 + 47_000_000) as u32;
        let seq_no = (47_000 + index as u64).into();
        stream.write_rtp(
            RtpWrite::new(pt, seq_no, time, wallclock, [0x1, 0x2, 0x3, 0x4]).nackable(true),
        );
        // Loss only in the middle, as `nack.rs`.
        if index == 10 {
            r.set_netem(lossy());
        }
        if index == 990 {
            r.set_netem(NetemConfig::new().latency(latency).seed(42));
        }
        progress(&mut l, &mut r)?;
    }
    let settle = l.duration() + Duration::from_secs(5);
    while l.duration() < settle {
        progress(&mut l, &mut r)?;
    }

    let mut sends: BTreeMap<u16, Vec<Duration>> = BTreeMap::new();
    for (at, event) in &l.events {
        let Some(RawPacket::RtpTx(header, buf)) = event.as_raw_packet() else {
            continue;
        };
        let seq = if header.payload_type == rtx_pt {
            let Some(bytes) = buf.get(header.header_len..header.header_len + 2) else {
                continue;
            };
            u16::from_be_bytes([bytes[0], bytes[1]])
        } else if header.payload_type == pt {
            header.sequence_number
        } else {
            continue;
        };
        sends
            .entry(seq)
            .or_default()
            .push(at.saturating_duration_since(l.start));
    }

    // Every packet arrived in the end, first or resent.
    let mut received: Vec<u16> = r
        .events
        .iter()
        .filter_map(|(_, e)| match e.as_raw_packet() {
            Some(RawPacket::RtpRx(p, b)) if p.payload_type == rtx_pt => {
                Some(u16::from_be_bytes(b.get(0..2)?.try_into().ok()?))
            }
            Some(RawPacket::RtpRx(p, _)) if p.payload_type == pt => Some(p.sequence_number),
            _ => None,
        })
        .collect();
    received.sort();
    received.dedup();
    assert_eq!(received.len(), num_packets, "packets received");

    Ok(sends)
}

fn most_resends(sends: &BTreeMap<u16, Vec<Duration>>) -> usize {
    sends
        .values()
        .map(|s| s.len().saturating_sub(1))
        .max()
        .unwrap_or(0)
}

/// Unlimited, as str0m answers by default, a NACK repeated before the resend
/// could come back is answered again.
#[test]
pub fn without_a_limit_every_nack_is_answered() -> Result<(), RtcError> {
    let sends = sends_through_loss(None, Duration::from_millis(60))?;
    let resent = sends.values().filter(|s| s.len() > 1).count();
    println!(
        "resent {resent} packets, at most {} times",
        most_resends(&sends)
    );
    assert!(most_resends(&sends) > 3);
    Ok(())
}

/// LiveKit's limit: at most 3 resends of a packet, each at least
/// min(100 ms, 2 × RTT) after its last send, and every packet still repaired.
#[test]
pub fn a_limited_packet_is_resent_three_times_at_most_and_spaced() -> Result<(), RtcError> {
    let sends = sends_through_loss(Some(ResendLimit::LIVEKIT), Duration::from_millis(60))?;
    let resent = sends.values().filter(|s| s.len() > 1).count();
    println!(
        "resent {resent} packets, at most {} times",
        most_resends(&sends)
    );
    assert!(resent > 0, "no packet was resent");
    assert!(most_resends(&sends) <= 3);
    // The RTT is 120 ms: the spacing is the limit's 100 ms. Times are those
    // of the events, polled in the test's steps of a few ms.
    for (seq, at) in &sends {
        for pair in at.windows(2) {
            let gap = pair[1].saturating_sub(pair[0]);
            assert!(
                gap >= Duration::from_millis(95),
                "packet {seq} sent again after {gap:?}: {at:?}"
            );
        }
    }
    Ok(())
}

/// Over a short round trip (5 ms each way), resends are spaced by twice the
/// RTT, not the limit's 100 ms: once a receiver report gave the RTT, it
/// holds, even through reports that cannot give one (those of the RTX
/// SSRC, those before a sender report). Else every repair waits 100 ms
/// after the first send, which a receiver on a LAN sees as a freeze.
#[test]
pub fn a_short_round_trip_spaces_resends_by_it() -> Result<(), RtcError> {
    let sends = sends_through_loss(Some(ResendLimit::LIVEKIT), Duration::from_millis(5))?;
    // Packets first sent once the RTT is known (sender reports every second).
    let mut first_resend: Vec<Duration> = sends
        .values()
        .filter(|at| {
            at.first()
                .is_some_and(|first| *first > Duration::from_secs(3))
        })
        .filter_map(|at| Some(at.get(1)?.saturating_sub(*at.first()?)))
        .collect();
    first_resend.sort();
    println!("first resends after {first_resend:?}");
    assert!(!first_resend.is_empty(), "no packet was resent");
    let slowest = first_resend.last().copied().unwrap_or_default();
    // Twice the RTT is 20 ms; this client NACKs on 33 ms ticks, so first
    // resends come 30 to 70 ms after the first send. Never the 100 ms of
    // the limit.
    assert!(
        slowest < Duration::from_millis(100),
        "a first resend came {slowest:?} after the first send"
    );
    Ok(())
}
