//! What a browser sends in ALR must come back received in the transport-wide feedback (P1-55).
//!
//! When its encoder sends less than its target, Chrome fills the gap with padding and probes:
//! padding-only packets on the RTX SSRC, RTX copies of packets already sent, and padding-only
//! packets on the media SSRC. Each carries its own transport-wide sequence number. One reported
//! lost makes Chrome's loss-based estimate fall to the acknowledged rate.

use std::net::{Ipv4Addr, SocketAddr};
use std::time::{Duration, Instant};

use str0m::_internal_test_exports::TestSrtp;
use str0m::change::SdpOffer;
use str0m::crypto::dtls::{KeyingMaterial, SrtpProfile};
use str0m::media::{Direction, MediaKind, Mid, Simulcast, SimulcastLayer};
use str0m::net::{Protocol, Receive};
use str0m::rtp::rtcp::Rtcp;
use str0m::rtp::{ExtensionValues, RawPacket, RtpHeader};
use str0m::{Input, Output};

mod common;
use common::{Peer, TestRtc, init_crypto_default, init_log, progress};

const L_ADDR: SocketAddr = SocketAddr::new(std::net::IpAddr::V4(Ipv4Addr::new(1, 1, 1, 1)), 1000);
const R_ADDR: SocketAddr = SocketAddr::new(std::net::IpAddr::V4(Ipv4Addr::new(2, 2, 2, 2)), 2000);
const PROFILE: SrtpProfile = SrtpProfile::AEAD_AES_128_GCM;

/// A receiver connected to a sender whose SSRCs it learns from the SDP (`simulcast` false: one
/// layer with `a=ssrc` and an FID group, as Chrome without simulcast) or from MID/RID
/// (`simulcast` true: no `a=ssrc` at all).
struct Setup {
    receiver: TestRtc,
    srtp: TestSrtp,
    mid: Mid,
    main: u32,
    rtx: u32,
    rid: Option<&'static str>,
    /// Whether packets carry MID and RID: Chrome drops them once a report
    /// acknowledged their SSRC.
    ids: bool,
}

fn setup(simulcast: bool) -> Setup {
    init_log();
    init_crypto_default();
    let configure = |config: str0m::RtcConfig| {
        config
            .clear_codecs()
            .enable_vp8(true)
            .set_rtp_mode(true)
            .set_reordering_size_video(0)
            .enable_raw_packets(true)
    };
    let mut sender = TestRtc::new_with_config(Peer::Left, configure);
    let mut receiver = TestRtc::new_with_config(Peer::Right, configure);
    sender.add_host_candidate(L_ADDR);
    receiver.add_host_candidate(R_ADDR);
    let layers = simulcast.then(|| {
        let mut s = Simulcast::new();
        for rid in ["l", "m", "h"] {
            s.add_send_layer(SimulcastLayer::new(rid));
        }
        s
    });
    let mut change = sender.sdp_api();
    let mid = change.add_media(MediaKind::Video, Direction::SendOnly, None, None, layers);
    let (offer, pending) = change.apply().unwrap();
    let sdp = offer.to_sdp_string();
    let (main, rtx, sdp) = if simulcast {
        let sdp = sdp
            .lines()
            .filter(|l| !l.starts_with("a=ssrc"))
            .collect::<Vec<_>>()
            .join("\r\n")
            + "\r\n";
        (2_869_047_233, 426_592_647, sdp)
    } else {
        let fid = sdp
            .lines()
            .find_map(|l| l.strip_prefix("a=ssrc-group:FID "))
            .expect("one layer with RTX declares an FID group");
        let mut ssrcs = fid.split(' ').map(|s| s.trim().parse::<u32>().unwrap());
        (ssrcs.next().unwrap(), ssrcs.next().unwrap(), sdp)
    };
    let offer = SdpOffer::from_sdp_string(&sdp).unwrap();
    let answer = receiver.sdp_api().accept_offer(offer).unwrap();
    sender.sdp_api().accept_answer(pending, answer).unwrap();
    while !sender.is_connected() || !receiver.is_connected() {
        assert!(
            sender.duration() < Duration::from_secs(10),
            "failed to connect"
        );
        progress(&mut sender, &mut receiver).unwrap();
    }
    let crypto = str0m::crypto::from_feature_flags();
    let material = KeyingMaterial::new(&[42; 56]);
    let srtp = TestSrtp::new(&crypto, PROFILE, &material);
    receiver._set_srtp_keys(material, PROFILE, false);
    drain(&mut receiver);
    receiver.events.clear();
    Setup {
        receiver,
        srtp,
        mid,
        main,
        rtx,
        rid: simulcast.then_some("h"),
        ids: true,
    }
}

/// What a packet is, as Chrome sends it in ALR.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Kind {
    Media,
    /// Padding only, on the RTX SSRC.
    RtxPadding,
    /// An RTX copy of an earlier media packet (`osn`), Chrome's payload padding.
    RtxCopy {
        osn: u16,
    },
    /// Padding only, on the media SSRC.
    MediaPadding,
}

impl Setup {
    fn send(&mut self, kind: Kind, seq: u16, twcc: u16) {
        let repair = matches!(kind, Kind::RtxPadding | Kind::RtxCopy { .. });
        let padding = matches!(kind, Kind::RtxPadding | Kind::MediaPadding);
        let header = RtpHeader {
            has_extension: true,
            has_padding: padding,
            marker: kind == Kind::Media,
            ssrc: if repair { self.rtx } else { self.main }.into(),
            payload_type: if repair { 97.into() } else { 96.into() },
            sequence_number: seq,
            timestamp: 3000 + u32::from(seq),
            ext_vals: ExtensionValues {
                mid: self.ids.then_some(self.mid),
                rid: self.rid.filter(|_| self.ids && !repair).map(Into::into),
                rid_repair: self.rid.filter(|_| self.ids && repair).map(Into::into),
                transport_cc: Some(twcc),
                ..Default::default()
            },
            ..Default::default()
        };
        let payload: Vec<u8> = match kind {
            Kind::Media => vec![0x10, 0x02, 0x03, 0x04],
            Kind::RtxPadding | Kind::MediaPadding => vec![0, 0, 0, 4],
            Kind::RtxCopy { osn } => [&osn.to_be_bytes()[..], &[0x10, 0x02, 0x03, 0x04]].concat(),
        };
        let packet = self
            .srtp
            .protect(header, u64::from(seq), &payload, self.receiver._exts());
        let receive = Receive {
            proto: Protocol::Udp,
            source: L_ADDR,
            destination: R_ADDR,
            contents: packet.as_slice().try_into().unwrap(),
        };
        let input = Input::Receive(self.receiver.last, receive);
        self.receiver.handle_input(input).unwrap();
        self.advance(Duration::from_millis(1));
    }

    fn advance(&mut self, duration: Duration) {
        let end = self.receiver.last + duration;
        loop {
            let next = drain(&mut self.receiver);
            if next > end {
                self.receiver.last = end;
                break;
            }
            self.receiver.last = next.max(self.receiver.last);
            let input = Input::Timeout(self.receiver.last);
            self.receiver.handle_input(input).unwrap();
        }
    }

    /// Every transport-wide sequence number reported, and whether received.
    fn feedback(&self) -> Vec<(u64, bool)> {
        let mut statuses = Vec::new();
        for (_, event) in &self.receiver.events {
            if let Some(RawPacket::RtcpTx(Rtcp::Twcc(twcc))) = event.as_raw_packet() {
                let receipts = twcc.clone().into_iter(self.receiver.start, 0.into());
                statuses.extend(receipts.map(|(seq, _, at)| (*seq, at.is_some())));
            }
        }
        statuses.sort_unstable();
        statuses.dedup();
        statuses
    }
}

fn drain(receiver: &mut TestRtc) -> Instant {
    loop {
        match receiver.poll_output().unwrap() {
            Output::Event(event) => receiver.events.push((receiver.last, event)),
            Output::Transmit(_) => {}
            Output::Timeout(next) => return next,
        }
    }
}

fn alr_traffic(simulcast: bool) -> Vec<(u64, bool)> {
    let mut s = setup(simulcast);
    let mut twcc = 1;
    // Media first: the receive stream is discovered.
    for seq in 100..110 {
        s.send(Kind::Media, seq, twcc);
        twcc += 1;
    }
    // Then ALR: padding on RTX, RTX copies of sent packets, padding on the media SSRC.
    s.send(Kind::RtxPadding, 500, twcc);
    s.send(Kind::RtxPadding, 501, twcc + 1);
    s.send(Kind::RtxCopy { osn: 105 }, 502, twcc + 2);
    s.send(Kind::RtxCopy { osn: 106 }, 503, twcc + 3);
    s.send(Kind::MediaPadding, 110, twcc + 4);
    s.send(Kind::Media, 111, twcc + 5);
    s.send(Kind::RtxPadding, 504, twcc + 6);
    s.advance(Duration::from_millis(200));
    s.feedback()
}

fn expected() -> Vec<(u64, bool)> {
    (1..=17).map(|seq| (seq, true)).collect()
}

#[test]
fn alr_padding_and_rtx_copies_are_reported_received_one_layer() {
    assert_eq!(alr_traffic(false), expected());
}

#[test]
fn alr_padding_and_rtx_copies_are_reported_received_simulcast() {
    assert_eq!(alr_traffic(true), expected());
}

/// Chrome with simulcast, once reports acknowledged its SSRCs, sends no MID
/// or RID any more. Padding on an RTX SSRC that never carried a repaired RID
/// (no loss yet, so no retransmission) names nothing the receiver knows; its
/// transport-wide sequence number must still come back received.
#[test]
fn alr_padding_on_an_rtx_ssrc_not_yet_linked_is_reported_received() {
    let mut s = setup(true);
    for seq in 100..110 {
        s.send(Kind::Media, seq, (seq - 99) as u16);
    }
    s.ids = false;
    s.send(Kind::Media, 110, 11);
    s.send(Kind::RtxPadding, 500, 12);
    s.send(Kind::RtxPadding, 501, 13);
    s.send(Kind::Media, 111, 14);
    s.advance(Duration::from_millis(200));
    let expected: Vec<(u64, bool)> = (1..=14).map(|seq| (seq, true)).collect();
    assert_eq!(s.feedback(), expected);
}
