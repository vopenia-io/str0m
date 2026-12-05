//! A retransmission that comes back hundreds of packets after its loss is still delivered
//! (P1-54b).
//!
//! At high bitrates a round trip carries far more than the 100 sequence numbers the receive
//! register used to keep: 100 ms of one-way latency and one packet a millisecond put the
//! retransmission of a loss about 200 packets later.

use std::time::Duration;

use netem::{NetemConfig, Probability, RandomLoss};
use str0m::format::Codec;
use str0m::media::MediaKind;
use str0m::rtp::rtcp::Rtcp;
use str0m::rtp::{RawPacket, RtpWrite, SeqNo, Ssrc};
use str0m::{Event, RtcError};

mod common;
use common::{connect_l_r, init_crypto_default, init_log, progress};

const PACKETS: u64 = 600;
const LOST: u64 = 100;
const FIRST_SEQ: u64 = 47_000;

#[test]
pub fn a_retransmission_hundreds_of_packets_late_is_delivered() -> Result<(), RtcError> {
    init_log();
    init_crypto_default();

    let (mut l, mut r) = connect_l_r();

    let latency = NetemConfig::new().latency(Duration::from_millis(100));
    r.set_netem(latency);
    l.set_netem(latency);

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

    let start = l.duration();
    let mut index = 0;
    while index < PACKETS {
        // One packet a millisecond: every packet due by now.
        while index < PACKETS && l.duration() >= start + Duration::from_millis(index) {
            let wallclock = l.start + l.duration();
            let seq_no: SeqNo = (FIRST_SEQ + index).into();
            let time = (index * 90 + 1_000_000) as u32;
            l.direct_api().stream_tx(&ssrc_tx).unwrap().write_rtp(
                RtpWrite::new(pt, seq_no, time, wallclock, [0x1, 0x2, 0x3, 0x4]).nackable(true),
            );
            if index == LOST {
                // This one packet is lost on the way to R: all loss until L has sent it.
                r.set_netem(latency.loss(RandomLoss::new(Probability::new(1.0))));
                let sent = |l: &common::TestRtc| {
                    l.events.iter().rev().take(64).any(|(_, e)| {
                        matches!(e.as_raw_packet(), Some(RawPacket::RtpTx(h, _))
                            if h.ssrc == ssrc_tx && u64::from(h.sequence_number) == *seq_no % 65_536)
                    })
                };
                while !sent(&l) {
                    progress(&mut l, &mut r)?;
                }
                r.set_netem(latency);
            }
            index += 1;
        }
        progress(&mut l, &mut r)?;
    }

    let settle = l.duration() + Duration::from_secs(3);
    while l.duration() < settle {
        progress(&mut l, &mut r)?;
    }

    let lost: SeqNo = (FIRST_SEQ + LOST).into();
    // The retransmission came back long after the loss: more than 100 packets in between.
    let rtx_position = r
        .events
        .iter()
        .filter_map(|(_, e)| match e.as_raw_packet() {
            Some(RawPacket::RtpRx(h, b)) => Some((
                h.ssrc,
                b.get(0..2).map(|o| u16::from_be_bytes([o[0], o[1]])),
            )),
            _ => None,
        })
        .position(|(ssrc, osn)| ssrc == ssrc_rtx && osn == Some((*lost % 65_536) as u16))
        .expect("R receives the retransmission");
    assert!(
        rtx_position as u64 > LOST + 100,
        "the retransmission comes {} packets after the loss",
        (rtx_position as u64).saturating_sub(LOST)
    );
    // The NACK may name an earlier lost packet and this one in its bitmask.
    let lost16 = (*lost % 65_536) as u16;
    let nacked = r.events.iter().any(|(_, e)| match e.as_raw_packet() {
        Some(RawPacket::RtcpTx(Rtcp::Nack(n))) => n.reports.iter().any(|e| {
            let offset = lost16.wrapping_sub(e.pid);
            offset == 0 || (1..=16).contains(&offset) && e.blp & (1 << (offset - 1)) != 0
        }),
        _ => false,
    });
    assert!(nacked, "R NACKs the lost packet");

    let delivered: Vec<u64> = r
        .events
        .iter()
        .filter_map(|(_, e)| match e {
            Event::RtpPacket(p) if p.header.ssrc == ssrc_tx => Some(*p.seq_no),
            _ => None,
        })
        .collect();
    assert!(
        delivered.contains(&*lost),
        "the retransmission of {} arrives about 200 packets later and is delivered",
        *lost
    );
    assert_eq!(delivered.iter().filter(|s| **s == *lost).count(), 1, "once");
    assert_eq!(delivered.len() as u64, PACKETS, "every packet, once");

    Ok(())
}
