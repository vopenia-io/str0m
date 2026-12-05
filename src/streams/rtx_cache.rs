use std::time::Duration;
use std::time::Instant;

use crate::io::DATAGRAM_MAX_PACKET_SIZE;
use crate::rtp_::SeqNo;

use super::RtpPacket;
use super::rtx_cache_buf::EvictingBuffer;
use super::send::ResendLimit;

const RTX_CACHE_SIZE_QUANTIZER: usize = 25;
const RTX_CACHE_QUANTIZE_SLOTS: usize = DATAGRAM_MAX_PACKET_SIZE / RTX_CACHE_SIZE_QUANTIZER;

/// A sent packet, with what its resends need to know.
#[derive(Debug)]
struct Cached {
    packet: RtpPacket,
    /// When it was last sent: first, or resent.
    last_sent: Instant,
    /// How many NACKs were answered for it.
    resends: u8,
}

#[derive(Debug)]
pub(crate) struct RtxCache {
    // Data, new additions here probably need to be cleared in [`clear`].
    packet_by_seq_no: EvictingBuffer<Cached>,

    // Technically we want [Option<SeqNo>; X] to indicate the absence of
    // a SeqNo. However We can half the storage space by using the sentinel
    // values SeqNo::MAX to indicate None
    seq_no_by_quantized_size: [SeqNo; RTX_CACHE_QUANTIZE_SLOTS],

    /// The configured age: packets are kept that long at least, and three
    /// round trips when that is longer (P1-54b, libwebrtc's RtpPacketHistory).
    min_age: Duration,
}

impl RtxCache {
    pub fn new(max_packet_count: usize, max_packet_age: Duration) -> Self {
        Self {
            packet_by_seq_no: EvictingBuffer::new(10, max_packet_age, max_packet_count),
            seq_no_by_quantized_size: [SeqNo::MAX; RTX_CACHE_QUANTIZE_SLOTS],
            min_age: max_packet_age,
        }
    }

    /// Keeps packets for max(the configured age, 3 × `rtt`). A cache
    /// configured with no age stays off.
    pub fn set_rtt(&mut self, rtt: Duration) {
        if self.min_age.is_zero() {
            return;
        }
        self.packet_by_seq_no
            .set_max_age(self.min_age.max(rtt.saturating_mul(3)));
    }

    pub fn cache_sent_packet(&mut self, packet: RtpPacket, now: Instant) {
        assert!(packet.nackable);
        let seq_no = packet.seq_no;
        let quantized_size = packet.payload.len() / RTX_CACHE_SIZE_QUANTIZER;
        let cached = Cached {
            packet,
            last_sent: now,
            resends: 0,
        };
        self.packet_by_seq_no.push(*seq_no, now, cached);
        self.seq_no_by_quantized_size[quantized_size] = seq_no;
        self.remove_old_packets(now);
    }

    pub fn last_cached_seq_no(&self) -> Option<SeqNo> {
        Some(self.packet_by_seq_no.last_position()?.into())
    }

    pub fn get_cached_packet_by_seq_no(&mut self, seq_no: SeqNo) -> Option<&mut RtpPacket> {
        self.packet_by_seq_no
            .get_mut(*seq_no)
            .map(|cached| &mut cached.packet)
    }

    /// Whether a NACK of `seq_no` at `now` may be answered under `limit`: the
    /// packet was resent fewer than `max_resends` times, and last sent, first
    /// or again, at least `limit.spacing(rtt)` ago. If so, counts it resent.
    pub fn admit_resend(
        &mut self,
        seq_no: SeqNo,
        now: Instant,
        limit: &ResendLimit,
        rtt: Option<Duration>,
    ) -> bool {
        let Some(cached) = self.packet_by_seq_no.get_mut(*seq_no) else {
            return false;
        };
        if cached.resends >= limit.max_resends
            || now.saturating_duration_since(cached.last_sent) < limit.spacing(rtt)
        {
            return false;
        }
        cached.resends += 1;
        cached.last_sent = now;
        true
    }

    pub fn get_cached_packet_smaller_than(&mut self, max_size: usize) -> Option<&mut RtpPacket> {
        let quantized_size = max_size / RTX_CACHE_SIZE_QUANTIZER;

        let seq_no = self.seq_no_by_quantized_size[..quantized_size]
            .iter()
            .rev()
            .filter(|seq_no| !seq_no.is_max())
            .find(|seq_no| self.packet_by_seq_no.contains(***seq_no))?;

        self.get_cached_packet_by_seq_no(*seq_no)
    }

    fn remove_old_packets(&mut self, now: Instant) {
        self.packet_by_seq_no.maybe_evict(now);
    }

    pub(crate) fn last_packet(&self) -> Option<&[u8]> {
        let cached = self.packet_by_seq_no.last()?;
        Some(cached.packet.payload.as_ref())
    }

    pub(crate) fn clear(&mut self) {
        self.packet_by_seq_no.clear();
        self.seq_no_by_quantized_size = [SeqNo::MAX; RTX_CACHE_QUANTIZE_SLOTS];
    }
}

#[cfg(test)]
mod test {
    use crate::rtp_::MediaTime;
    use crate::rtp_::RtpHeader;

    use super::*;

    fn after(now: Instant, millis: u64) -> Instant {
        now + Duration::from_millis(millis)
    }

    fn packet(now: Instant, seq_no: u64, millis: u64) -> RtpPacket {
        RtpPacket {
            header: RtpHeader::default(),
            seq_no: seq_no.into(),
            time: MediaTime::from_90khz(0),
            payload: millis.to_be_bytes().into(),
            vp8_patch: None,
            timestamp: after(now, millis),
            last_sender_info: None,
            nackable: true,
        }
    }

    #[test]
    fn rtx_cache_0_sized() {
        let now = Instant::now();
        let mut rtx_cache = RtxCache::new(0, Duration::from_secs(3));
        rtx_cache.cache_sent_packet(packet(now, 1, 10), after(now, 10));
        assert_eq!(
            Some(&mut packet(now, 1, 10)),
            rtx_cache.get_cached_packet_by_seq_no(1.into())
        );
        assert_eq!(
            Some(&mut packet(now, 1, 10)),
            rtx_cache.get_cached_packet_smaller_than(1000)
        );
    }

    #[test]
    fn rtx_cache_0_duration() {
        let now = Instant::now();
        let mut rtx_cache = RtxCache::new(10, Duration::from_secs(0));
        rtx_cache.cache_sent_packet(packet(now, 1, 10), after(now, 10));
        assert_eq!(None, rtx_cache.get_cached_packet_by_seq_no(1.into()));
        assert_eq!(None, rtx_cache.get_cached_packet_smaller_than(1000));
    }

    #[test]
    fn rtx_cache_1_sized() {
        let now = Instant::now();
        let mut rtx_cache = RtxCache::new(1, Duration::from_secs(3));
        rtx_cache.cache_sent_packet(packet(now, 1, 10), after(now, 10));
        assert_eq!(
            Some(&mut packet(now, 1, 10)),
            rtx_cache.get_cached_packet_by_seq_no(1.into())
        );
        assert_eq!(
            Some(&mut packet(now, 1, 10)),
            rtx_cache.get_cached_packet_smaller_than(1000)
        );
        assert_eq!(
            Some(&mut packet(now, 1, 10)),
            rtx_cache.get_cached_packet_smaller_than(25)
        );
        assert_eq!(None, rtx_cache.get_cached_packet_smaller_than(24));
        rtx_cache.cache_sent_packet(packet(now, 2, 20), after(now, 20));
        assert_eq!(
            Some(&mut packet(now, 2, 20)),
            rtx_cache.get_cached_packet_by_seq_no(2.into())
        );
    }

    #[test]
    fn rtx_cache_100_sized_backwards() {
        let now = Instant::now();
        let mut rtx_cache = RtxCache::new(100, Duration::from_secs(3));

        for i in 1..=200 {
            let seq_no = 201 - i;
            let pkt = packet(now, seq_no, (201 - i) * 10);
            let now = after(now, i * 10);
            rtx_cache.cache_sent_packet(pkt, now);
        }

        assert_eq!(
            Some(&mut packet(now, 200, 2000)),
            rtx_cache.get_cached_packet_by_seq_no(200.into())
        );
        assert_eq!(None, rtx_cache.get_cached_packet_by_seq_no(100.into()));
        assert_eq!(None, rtx_cache.get_cached_packet_by_seq_no(101.into()));
    }

    const LIMIT: ResendLimit = ResendLimit::LIVEKIT;

    #[test]
    fn a_nack_soon_after_the_first_send_is_not_answered() {
        let now = Instant::now();
        let mut rtx_cache = RtxCache::new(100, Duration::from_secs(3));
        rtx_cache.cache_sent_packet(packet(now, 1, 0), now);
        assert!(!rtx_cache.admit_resend(1.into(), after(now, 99), &LIMIT, None));
        assert!(rtx_cache.admit_resend(1.into(), after(now, 100), &LIMIT, None));
    }

    #[test]
    fn resends_are_spaced_and_counted() {
        let now = Instant::now();
        let mut rtx_cache = RtxCache::new(100, Duration::from_secs(3));
        rtx_cache.cache_sent_packet(packet(now, 1, 0), now);
        assert!(rtx_cache.admit_resend(1.into(), after(now, 150), &LIMIT, None));
        // A NACK repeated before the resend could arrive.
        assert!(!rtx_cache.admit_resend(1.into(), after(now, 200), &LIMIT, None));
        assert!(rtx_cache.admit_resend(1.into(), after(now, 250), &LIMIT, None));
        assert!(rtx_cache.admit_resend(1.into(), after(now, 400), &LIMIT, None));
        // Three resends: no more, however late.
        assert!(!rtx_cache.admit_resend(1.into(), after(now, 2000), &LIMIT, None));
    }

    #[test]
    fn a_short_round_trip_spaces_resends_by_two_of_it() {
        let now = Instant::now();
        let mut rtx_cache = RtxCache::new(100, Duration::from_secs(3));
        rtx_cache.cache_sent_packet(packet(now, 1, 0), now);
        let rtt = Some(Duration::from_millis(20));
        assert!(!rtx_cache.admit_resend(1.into(), after(now, 39), &LIMIT, rtt));
        assert!(rtx_cache.admit_resend(1.into(), after(now, 40), &LIMIT, rtt));
        // A long round trip is capped at the limit's spacing.
        let rtt = Some(Duration::from_millis(400));
        assert!(rtx_cache.admit_resend(1.into(), after(now, 140), &LIMIT, rtt));
    }

    #[test]
    fn a_limit_per_round_trip_spaces_by_half_of_it_up_to_ten_times() {
        let now = Instant::now();
        let mut rtx_cache = RtxCache::new(100, Duration::from_secs(3));
        rtx_cache.cache_sent_packet(packet(now, 1, 0), now);
        let limit = ResendLimit::PER_ROUND_TRIP;
        let rtt = Some(Duration::from_millis(40));
        assert!(!rtx_cache.admit_resend(1.into(), after(now, 19), &limit, rtt));
        let admitted = (1..=30_u64)
            .filter(|i| rtx_cache.admit_resend(1.into(), after(now, i * 40), &limit, rtt))
            .count();
        assert_eq!(admitted, 10);
    }

    #[test]
    fn a_packet_out_of_the_cache_is_not_admitted() {
        let now = Instant::now();
        let mut rtx_cache = RtxCache::new(100, Duration::from_secs(3));
        assert!(!rtx_cache.admit_resend(7.into(), after(now, 500), &LIMIT, None));
    }

    /// Whatever the NACKs' times, the round trip and the limit: a packet is
    /// resent at most `max_resends` times, each resend at least the spacing
    /// after the previous send, and a NACK past the spacing is answered
    /// while resends remain.
    #[test]
    fn resends_never_exceed_the_limit_whatever_the_nacks() {
        use rand::rngs::StdRng;
        use rand::{Rng, SeedableRng};
        for seed in 0..500_u64 {
            let mut rng = StdRng::seed_from_u64(seed);
            let limit = ResendLimit {
                max_resends: rng.random_range(0..6),
                max_spacing: Duration::from_millis(rng.random_range(0..300)),
                rtt_percent: rng.random_range(0..400),
            };
            let rtt = rng
                .random_bool(0.5)
                .then(|| Duration::from_millis(rng.random_range(0..400)));
            let spacing = limit.spacing(rtt);
            let now = Instant::now();
            let mut rtx_cache = RtxCache::new(100, Duration::from_secs(30));
            rtx_cache.cache_sent_packet(packet(now, 1, 0), now);
            let mut last_sent = now;
            let mut resends = 0;
            let mut at = now;
            for _ in 0..40 {
                at += Duration::from_millis(rng.random_range(0..200));
                let admitted = rtx_cache.admit_resend(1.into(), at, &limit, rtt);
                let expected =
                    resends < limit.max_resends && at.duration_since(last_sent) >= spacing;
                assert_eq!(admitted, expected, "seed {seed}");
                if admitted {
                    resends += 1;
                    last_sent = at;
                }
            }
            assert!(resends <= limit.max_resends, "seed {seed}");
        }
    }

    #[test]
    fn rtx_cache_eviction() {
        let now = Instant::now();
        // Cache can take all entries
        let mut rtx_cache = RtxCache::new(400, Duration::from_secs(1));
        for i in 1..=200 {
            let seq_no = i;
            let pkt = packet(now, seq_no, i * 10);
            let now = after(now, i * 10);
            rtx_cache.cache_sent_packet(pkt, now);
        }

        assert_eq!(None, rtx_cache.get_cached_packet_by_seq_no(99.into()));

        assert_eq!(
            Some(&mut packet(now, 100, 1000)),
            rtx_cache.get_cached_packet_by_seq_no(100.into())
        );
        assert_eq!(
            Some(&mut packet(now, 200, 2000)),
            rtx_cache.get_cached_packet_by_seq_no(200.into())
        );
    }
}
