//! An `Rtc` configured with `set_audio_transport_cc(false)` negotiates no
//! transport-wide congestion control on audio m-lines, as an offerer and as an
//! answerer, while video keeps it.
//!
//! libwebrtc turns on periodic probing in the application-limited region for
//! a sender whose audio stream carries the transport-wide sequence number;
//! an SFU that leaves it off audio keeps a publishing browser from that
//! probing.

use std::net::Ipv4Addr;
use std::time::Duration;

use str0m::media::{Direction, MediaKind};
use str0m::rtp::RawPacket;
use str0m::{RtcConfig, RtcError};

mod common;
use common::{Peer, TestRtc, init_crypto_default, init_log, progress};

const TWCC_URI: &str = "http://www.ietf.org/id/draft-holmer-rmcat-transport-wide-cc-extensions-01";

/// The lines of the first m-line of `kind` ("audio" or "video") in `sdp`.
fn section<'a>(sdp: &'a str, kind: &str) -> Vec<&'a str> {
    let mut lines = sdp
        .lines()
        .skip_while(|l| !l.starts_with(&format!("m={kind} ")));
    let mut out: Vec<&str> = lines.next().into_iter().collect();
    out.extend(lines.take_while(|l| !l.starts_with("m=")));
    out
}

fn has_twcc_extmap(lines: &[&str]) -> bool {
    lines
        .iter()
        .any(|l| l.starts_with("a=extmap:") && l.contains(TWCC_URI))
}

fn has_twcc_feedback(lines: &[&str]) -> bool {
    lines
        .iter()
        .any(|l| l.starts_with("a=rtcp-fb:") && l.ends_with(" transport-cc"))
}

fn without_audio_twcc(config: RtcConfig) -> RtcConfig {
    config
        .set_audio_transport_cc(false)
        .enable_raw_packets(true)
}

#[test]
pub fn an_answer_leaves_transport_cc_off_audio() -> Result<(), RtcError> {
    init_log();
    init_crypto_default();

    // L is a browser with the default config; R is the SFU that answers.
    let mut l = TestRtc::new_with_config(Peer::Left, |c| c.enable_raw_packets(true));
    let mut r = TestRtc::new_with_config(Peer::Right, without_audio_twcc);
    l.add_host_candidate((Ipv4Addr::new(1, 1, 1, 1), 1000).into());
    r.add_host_candidate((Ipv4Addr::new(2, 2, 2, 2), 2000).into());

    let mut change = l.sdp_api();
    let audio = change.add_media(MediaKind::Audio, Direction::SendRecv, None, None, None);
    let video = change.add_media(MediaKind::Video, Direction::SendRecv, None, None, None);
    let (offer, pending) = change.apply().unwrap();

    let offer_sdp = offer.to_sdp_string();
    assert!(
        has_twcc_extmap(&section(&offer_sdp, "audio")),
        "the default config offers it on audio: {offer_sdp}"
    );

    let answer = r.rtc.sdp_api().accept_offer(offer)?;
    let answer_sdp = answer.to_sdp_string();
    let answer_audio = section(&answer_sdp, "audio");
    let answer_video = section(&answer_sdp, "video");
    assert!(!has_twcc_extmap(&answer_audio), "{answer_sdp}");
    assert!(!has_twcc_feedback(&answer_audio), "{answer_sdp}");
    assert!(has_twcc_extmap(&answer_video), "{answer_sdp}");
    assert!(has_twcc_feedback(&answer_video), "{answer_sdp}");

    l.rtc.sdp_api().accept_answer(pending, answer)?;

    loop {
        if l.is_connected() || r.is_connected() {
            break;
        }
        progress(&mut l, &mut r)?;
    }
    let max = l.last.max(r.last);
    l.last = max;
    r.last = max;

    // Both sides send audio and video for a second.
    let opus = l.params_opus().pt();
    let vp8 = l.params_vp8().pt();
    let mut last_write = None;
    while l.duration() < Duration::from_secs(1) {
        let due =
            last_write.is_none_or(|t: Duration| l.duration() >= t + Duration::from_millis(20));
        if due {
            last_write = Some(l.duration());
            for peer in [&mut l, &mut r] {
                let wallclock = peer.start + peer.duration();
                let time = peer.duration().into();
                if let Some(w) = peer.writer(audio) {
                    w.write(opus, wallclock, time, vec![1_u8; 80])?;
                }
                if let Some(w) = peer.writer(video) {
                    w.write(vp8, wallclock, time, vec![1_u8; 1000])?;
                }
            }
        }
        progress(&mut l, &mut r)?;
    }

    for (name, peer) in [("L", &l), ("R", &r)] {
        let (mut audio_sent, mut video_twcc) = (0, 0);
        for (_, event) in &peer.events {
            let Some(RawPacket::RtpTx(header, _)) = event.as_raw_packet() else {
                continue;
            };
            if header.payload_type == opus {
                audio_sent += 1;
                assert_eq!(
                    header.ext_vals.transport_cc, None,
                    "{name} sent audio with a transport-wide sequence number"
                );
            } else if header.payload_type == vp8 && header.ext_vals.transport_cc.is_some() {
                video_twcc += 1;
            }
        }
        assert!(audio_sent > 10, "{name} sent {audio_sent} audio packets");
        assert!(
            video_twcc > 10,
            "{name} numbered {video_twcc} video packets"
        );
    }

    Ok(())
}

#[test]
pub fn an_offer_leaves_transport_cc_off_audio() -> Result<(), RtcError> {
    init_log();
    init_crypto_default();

    let mut r = TestRtc::new_with_config(Peer::Right, without_audio_twcc);
    let mut change = r.sdp_api();
    change.add_media(MediaKind::Audio, Direction::SendOnly, None, None, None);
    change.add_media(MediaKind::Video, Direction::SendOnly, None, None, None);
    let (offer, _pending) = change.apply().unwrap();

    let sdp = offer.to_sdp_string();
    let audio = section(&sdp, "audio");
    let video = section(&sdp, "video");
    assert!(!has_twcc_extmap(&audio), "{sdp}");
    assert!(!has_twcc_feedback(&audio), "{sdp}");
    assert!(has_twcc_extmap(&video), "{sdp}");
    assert!(has_twcc_feedback(&video), "{sdp}");

    Ok(())
}
