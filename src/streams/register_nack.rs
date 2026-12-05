use std::ops::Range;
use std::time::{Duration, Instant};

use crate::rtp_::{Nack, NackEntry, ReportList, SeqNo};

/// Number of out of order packets we keep track of for reports
const MAX_MISORDER: u64 = 100;

/// The max number of NACKs we perform for a single packet, by default.
const MAX_NACKS: u8 = 5;

/// How a receiver NACKs a missing packet.
///
/// NACKs go out in rounds, at most every 33 ms. A packet still missing is
/// NACKed again in a later round once `retry_interval` has passed since its
/// last NACK, up to `max_nacks` times.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NackPolicy {
    /// NACKs of one packet, at most.
    pub max_nacks: u8,
    /// Time between two NACKs of one packet, at least.
    pub retry_interval: Duration,
}

impl NackPolicy {
    /// str0m's: every round, up to 5 times.
    pub const STR0M: NackPolicy = NackPolicy {
        max_nacks: MAX_NACKS,
        retry_interval: Duration::ZERO,
    };

    /// Close to libwebrtc's: once per round trip, up to 10 times.
    pub const fn chrome_like(rtt: Duration) -> NackPolicy {
        NackPolicy {
            max_nacks: 10,
            retry_interval: rtt,
        }
    }
}

impl Default for NackPolicy {
    fn default() -> Self {
        Self::STR0M
    }
}

/// Circular buffer size
const BUFFER_SIZE: u64 = MAX_MISORDER + 1;

#[derive(Debug)]
pub struct NackRegister {
    /// Status of packets indexed by wrapping SeqNo.
    packets: Vec<PacketStatus>,

    /// Range of seq numbers considered NACK reporting.
    active: Option<Range<SeqNo>>,
}

#[derive(Debug, Default, Clone, Copy)]
struct PacketStatus {
    received: bool,
    nack_count: u8,
    last_nack: Option<Instant>,
}

impl PacketStatus {
    fn needs_nack(&self, now: Instant, policy: &NackPolicy) -> bool {
        !self.received
            && self.nack_count < policy.max_nacks
            && self
                .last_nack
                .is_none_or(|at| now.saturating_duration_since(at) >= policy.retry_interval)
    }

    fn nacked(&mut self, now: Instant) {
        self.nack_count += 1;
        self.last_nack = Some(now);
    }

    fn mark_received(&mut self) -> bool {
        let new = !self.received;
        self.received = true;
        new
    }

    fn reset(&mut self) {
        self.received = false;
        self.nack_count = 0;
        self.last_nack = None;
    }
}

struct NackIterator<'a> {
    reg: &'a mut NackRegister,
    next: u64,
    end: u64,
    now: Instant,
    policy: NackPolicy,
}

impl<'a> Iterator for NackIterator<'a> {
    type Item = NackEntry;

    fn next(&mut self) -> Option<Self::Item> {
        let (now, policy) = (self.now, self.policy);
        self.next = (self.next..=self.end)
            .find(|s| self.reg.packet_mut((*s).into()).needs_nack(now, &policy))?;

        let mut entry = NackEntry {
            pid: self.next as u16,
            blp: 0,
        };

        self.reg.packet_mut(self.next.into()).nacked(now);
        self.next += 1;

        for (i, s) in (self.next..self.end).take(16).enumerate() {
            let packet = self.reg.packet_mut(s.into());
            if packet.needs_nack(now, &policy) {
                packet.nacked(now);
                entry.blp |= 1 << i
            }
            self.next += 1;
        }

        Some(entry)
    }
}

impl NackRegister {
    /// Creates a new register.
    ///
    /// The max_seq_no is to provide a starting point for ROC calculations.
    pub fn new(max_seq_no: Option<SeqNo>) -> Self {
        let mut n = NackRegister {
            packets: vec![PacketStatus::default(); BUFFER_SIZE as usize],
            active: None,
        };

        if let Some(seq) = max_seq_no {
            n.init_with_seq(seq);
        }

        n
    }

    pub fn accepts(&self, seq: SeqNo) -> bool {
        let Some(active) = self.active.clone() else {
            // if we don't have initialized, we do want the first packet.
            return true;
        };

        // behind the window
        if seq < active.start {
            return false;
        }

        !self.packet(seq).received || seq > active.end
    }

    pub fn update(&mut self, seq: SeqNo) -> bool {
        let Some(active) = self.active.clone() else {
            // automatically pick up the first seq number
            self.init_with_seq(seq);
            return true;
        };

        if seq < active.start {
            // skip old seq numbers, report as not new
            return false;
        }

        let new = !self.packet_mut(seq).received || seq > active.end;

        let end = active.end.max(seq);

        let start: SeqNo = {
            let min = end.saturating_sub(MAX_MISORDER);
            let mut start = (*active.start).max(min);
            while start < *end {
                if !self.packet_mut(start.into()).received && start != *seq {
                    break;
                }
                start += 1;
            }
            start.into()
        };

        // reset packets that are rolling our of the nack window
        for (i, s) in (*active.start..*start).enumerate() {
            let p = self.packet_mut(s.into());
            if !p.received && s != *seq {
                trace!("Seq no {} missing after {} attempts", s, p.nack_count);
            }
            self.packet_mut(s.into()).reset();

            if i > self.packets.len() {
                // we have reset all entries already
                break;
            }
        }

        if (start..=end).contains(&seq) {
            self.packet_mut(seq).mark_received();
        }

        self.active = Some(start..end);

        new
    }

    fn init_with_seq(&mut self, seq: SeqNo) {
        self.active = Some(seq..seq);
        self.packet_mut(seq).mark_received();
    }

    pub fn max_seq(&self) -> Option<SeqNo> {
        self.active.as_ref().map(|a| a.end)
    }

    /// Create a new nack report
    ///
    /// This modifies the state as it counts how many times packets have been nacked
    pub fn nack_reports(
        &mut self,
        now: Instant,
        policy: &NackPolicy,
    ) -> Option<impl Iterator<Item = Nack>> {
        let Range { start, end } = self.active.clone()?;
        let start =
            (*start..=*end).find(|s| self.packet_mut((*s).into()).needs_nack(now, policy))?;

        Some(
            ReportList::lists_from_iter(NackIterator {
                reg: self,
                next: start,
                end: *end,
                now,
                policy: *policy,
            })
            .into_iter()
            .map(|reports| {
                Nack {
                    sender_ssrc: 0.into(),
                    ssrc: 0.into(), // changed when sending
                    reports,
                }
            }),
        )
    }

    fn as_index(&self, seq: SeqNo) -> usize {
        (*seq % self.packets.len() as u64) as usize
    }

    fn packet(&self, seq: SeqNo) -> &PacketStatus {
        let index = self.as_index(seq);
        &self.packets[index]
    }

    fn packet_mut(&mut self, seq: SeqNo) -> &mut PacketStatus {
        let index = self.as_index(seq);
        &mut self.packets[index]
    }
}

#[cfg(test)]
mod test {
    use std::ops::Range;

    use std::time::{Duration, Instant};

    use crate::streams::register_nack::MAX_MISORDER;

    use super::{NackPolicy, NackRegister};

    fn assert_update(
        reg: &mut NackRegister,
        seq: u64,
        expect_new: bool,
        expect_received: bool,
        expect_active: Range<u64>,
    ) {
        assert_eq!(
            reg.update(seq.into()),
            expect_new,
            "seq {} was expected to{} be new",
            seq,
            if expect_new { "" } else { " NOT" }
        );
        let active = reg.active.clone().expect("nack range");
        assert_eq!(
            reg.packet_mut(seq.into()).received,
            expect_received,
            "seq {} expected to{} be received in {:?}",
            seq,
            if expect_received { "" } else { " NOT" },
            active
        );
        assert_eq!(active, expect_active.start.into()..expect_active.end.into());
        assert_not_dirty(reg);
    }

    fn assert_not_dirty(reg: &NackRegister) {
        // we should leave no dirty state outside of the nack window
        let active = reg.active.clone().expect("nack range");
        let active = (*active.start..=*active.end)
            .map(|seq| reg.as_index(seq.into()))
            .collect::<Vec<_>>();

        for i in 0..reg.packets.len() {
            if active.contains(&i) {
                continue;
            }
            assert!(
                !reg.packets[i].received && reg.packets[i].nack_count == 0,
                "dirty state at index {} outside of nack window {:?}",
                i,
                active,
            );
        }
    }

    #[test]
    fn active_window_sliding() {
        let mut reg = NackRegister::new(None);

        assert!(reg.accepts(10.into()));
        assert_update(&mut reg, 10, true, true, 10..10);

        // packet before window start is ignored
        assert!(!reg.accepts(9.into()));
        assert_update(&mut reg, 9, false, false, 10..10);

        // duped packet
        assert!(!reg.accepts(10.into()));
        assert_update(&mut reg, 10, false, true, 10..10);

        // future packets accepted, window not sliding
        let next = 10 + MAX_MISORDER;
        assert!(reg.accepts(next.into()));
        assert_update(&mut reg, next, true, true, 11..next);
        let next = 11 + MAX_MISORDER;
        assert!(reg.accepts(next.into()));
        assert_update(&mut reg, next, true, true, 11..next);

        // future packet accepted, sliding window
        let next = 12 + MAX_MISORDER;
        assert!(reg.accepts(next.into()));
        assert_update(&mut reg, next, true, true, 12..next);

        // older packet received within window
        let next = 13;
        assert!(reg.accepts(next.into()));
        assert_update(&mut reg, next, true, true, 12..(12 + MAX_MISORDER));

        // do not want the same packet again
        assert!(!reg.accepts(next.into()));

        // future packet accepted, sliding window start skips over received
        let next = 13 + MAX_MISORDER;
        assert!(reg.accepts(next.into()));
        assert_update(&mut reg, next, true, true, 14..next);

        // do not want the same packet again
        assert!(!reg.accepts(next.into()));

        // older packet accepted, window star moves ahead
        let next = 14;
        assert!(reg.accepts(next.into()));
        assert_update(&mut reg, next, true, false, 15..(13 + MAX_MISORDER));
    }

    #[test]
    fn nack_report_none() {
        let mut reg = NackRegister::new(None);
        assert!(
            reg.nack_reports(Instant::now(), &NackPolicy::STR0M)
                .is_none()
        );

        reg.update(110.into());
        assert!(
            reg.nack_reports(Instant::now(), &NackPolicy::STR0M)
                .is_none()
        );

        reg.update(111.into());
        assert!(
            reg.nack_reports(Instant::now(), &NackPolicy::STR0M)
                .is_none()
        );
    }

    #[test]
    fn nack_test_huge_seq_gap_no_hang() {
        let mut reg = NackRegister::new(None);

        reg.update(0.into());
        reg.update(18446744073709551515.into());
    }

    #[test]
    fn nack_report_one() {
        let mut reg = NackRegister::new(None);
        assert!(
            reg.nack_reports(Instant::now(), &NackPolicy::STR0M)
                .is_none()
        );

        reg.update(110.into());
        assert!(
            reg.nack_reports(Instant::now(), &NackPolicy::STR0M)
                .is_none()
        );

        reg.update(112.into());
        let report = reg
            .nack_reports(Instant::now(), &NackPolicy::STR0M)
            .map(Vec::from_iter)
            .expect("some report");
        assert!(report.len() == 1);
        assert_eq!(report[0].reports.len(), 1);
        assert_eq!(report[0].reports[0].pid, 111);
        assert_eq!(report[0].reports[0].blp, 0);
    }

    #[test]
    fn nack_report_two() {
        let mut reg = NackRegister::new(None);
        assert!(
            reg.nack_reports(Instant::now(), &NackPolicy::STR0M)
                .is_none()
        );

        reg.update(110.into());
        assert!(
            reg.nack_reports(Instant::now(), &NackPolicy::STR0M)
                .is_none()
        );

        reg.update(113.into());
        let report = reg
            .nack_reports(Instant::now(), &NackPolicy::STR0M)
            .map(Vec::from_iter)
            .expect("some report");
        assert!(report.len() == 1);
        assert_eq!(report[0].reports.len(), 1);
        assert_eq!(report[0].reports[0].pid, 111);
        assert_eq!(report[0].reports[0].blp, 0b1);
    }

    #[test]
    fn nack_report_with_hole() {
        let mut reg = NackRegister::new(None);

        for i in &[100, 101, 103, 105, 106, 107, 108, 109, 110] {
            reg.update((*i).into());
        }

        let report = reg
            .nack_reports(Instant::now(), &NackPolicy::STR0M)
            .map(Vec::from_iter)
            .expect("some report");
        assert!(report.len() == 1);
        assert_eq!(report[0].reports.len(), 1);
        assert_eq!(report[0].reports[0].pid, 102);
        assert_eq!(report[0].reports[0].blp, 0b10);
    }

    #[test]
    fn nack_report_stop_at_17() {
        let mut reg = NackRegister::new(None);

        let seq = &[
            100, 101, 103, 104, 105, 106, 107, 108, 109, 110, //
            111, 112, 113, 114, 115, 116, 117, 118, 119, 120, //
            121, 122, 123, 125,
        ];

        for i in seq {
            reg.update((*i).into());
        }

        let report = reg
            .nack_reports(Instant::now(), &NackPolicy::STR0M)
            .map(Vec::from_iter)
            .expect("some report");
        assert_eq!(report.len(), 1);
        assert_eq!(report[0].reports.len(), 2);
        assert_eq!(report[0].reports[0].pid, 102);
        assert_eq!(report[0].reports[0].blp, 0);
    }

    #[test]
    fn nack_report_hole_at_17() {
        let mut reg = NackRegister::new(None);

        let seq = &[
            100, 101, 103, 104, 105, 106, 107, 108, 109, 110, //
            111, 112, 113, 114, 115, 116, 117, 119, 120, 121, //
            122, 123, 124, 125, 126, 127, 128, 129,
        ];

        for i in seq {
            reg.update((*i).into());
        }

        let report = reg
            .nack_reports(Instant::now(), &NackPolicy::STR0M)
            .map(Vec::from_iter)
            .expect("some report");
        assert_eq!(report.len(), 1);
        assert_eq!(report[0].reports.len(), 1);
        assert_eq!(report[0].reports[0].pid, 102);
        assert_eq!(report[0].reports[0].blp, 0b1000_0000_0000_0000);
    }

    #[test]
    fn nack_report_no_stop_all_there() {
        let mut reg = NackRegister::new(None);

        let seq = &[
            100, 101, 102, 103, 104, 105, 106, 107, 108, 109, 110, //
            111, 112, 113, 114, 115, 116, 117, 118, 119, 120, 121, //
            122, 123, 124, 125, 126, 127, 128, 129,
        ];

        for i in seq {
            reg.update((*i).into());
        }

        assert!(
            reg.nack_reports(Instant::now(), &NackPolicy::STR0M)
                .is_none()
        );
    }

    #[test]
    fn nack_report_rtx() {
        let mut reg = NackRegister::new(None);
        for i in &[
            100, 101, 102, 103, 104, 105, //
        ] {
            reg.update((*i).into());
        }
        assert!(
            reg.nack_reports(Instant::now(), &NackPolicy::STR0M)
                .is_none()
        );
        let active = reg.active.clone().expect("nack range");
        assert_eq!(*active.start, 105);

        for i in &[
            106, 108, 109, 110, 111, 112, 113, 114, 115, //
        ] {
            reg.update((*i).into());
        }
        assert!(
            reg.nack_reports(Instant::now(), &NackPolicy::STR0M)
                .is_some()
        );
        let active = reg.active.clone().expect("nack range");
        assert_eq!(*active.start, 107);

        reg.update(107.into()); // Got 107 via RTX

        let nacks = reg
            .nack_reports(Instant::now(), &NackPolicy::STR0M)
            .map(Vec::from_iter);
        assert!(
            nacks.is_none(),
            "Expected no NACKs to be generated after repairing the stream, got {nacks:?}"
        );
        let active = reg.active.clone().expect("nack range");
        assert_eq!(*active.start, 115);
    }

    #[test]
    fn nack_report_rollover_rtx() {
        // This test is checking that after rollover nacks are not skipped because of
        // packet position that would remain marked as received from before the rollover
        let mut reg = NackRegister::new(None);
        for i in &[
            100, 101, 102, 103, 104, 105, 106, 108, 109, 110, 111, 112, 113, 114, 115,
        ] {
            reg.update((*i).into());
        }

        reg.update(107.into()); // Got 107 via RTX
        let active = reg.active.clone().expect("nack range");
        assert_eq!(*active.start, 115);

        for i in 116..3106 {
            reg.update(i.into());
        }
        let active = reg.active.clone().expect("nack range");
        assert_eq!(*active.start, 3105);

        for i in &[3106, 3108, 3109, 3110, 3111, 3112, 3113, 3114, 3115] {
            reg.update((*i).into()); // Missing at postion 107 again
        }

        let active = reg.active.clone().expect("nack range");
        assert_eq!(*active.start, 3107);
    }

    #[test]
    fn nack_report_rollover_rtx_with_seq_jump() {
        let mut reg = NackRegister::new(None);

        // 2999 is missing
        for i in 0..2999 {
            reg.update(i.into());
        }

        // 3002 is missing
        reg.update(3003.into());
        reg.update(3004.into());
        reg.update(3000.into());
        reg.update(3001.into());

        let reports = reg
            .nack_reports(Instant::now(), &NackPolicy::STR0M)
            .map(Vec::from_iter)
            .expect("some report");
        assert_eq!(reports.len(), 1);
        assert_eq!(reports[0].reports[0].pid, 2999);
        assert_eq!(reports[0].reports[0].blp, 4);
    }

    #[test]
    fn out_of_order_and_rollover() {
        let mut reg = NackRegister::new(None);

        reg.update(2998.into());
        reg.update(2999.into());

        // receive older packet
        reg.update(2995.into());

        // wrap
        for i in 3000..5995 {
            reg.update(i.into());
        }

        // 5995 is missing

        reg.update(5996.into());
        reg.update(5997.into());

        let reports = reg
            .nack_reports(Instant::now(), &NackPolicy::STR0M)
            .map(Vec::from_iter)
            .expect("some report");
        assert_eq!(reports.len(), 1);
        assert_eq!(reports[0].reports[0].pid, 5995);
    }

    #[test]
    fn nack_check_on_seq_rollover() {
        let range = 65530..65541;
        let missing = [65535_u64, 65536_u64, 65537_u64];
        let expected = [65535_u16, 0_u16, 1_u16];

        for (missing, expected) in missing.iter().zip(expected.iter()) {
            let mut seqs: Vec<_> = range.clone().collect();
            let mut reg = NackRegister::new(None);

            seqs.retain(|x| *x != *missing);
            for i in seqs.as_slice() {
                reg.update((*i).into());
            }

            let reports = reg
                .nack_reports(Instant::now(), &NackPolicy::STR0M)
                .map(Vec::from_iter)
                .expect("some report");
            let pid = reports[0].reports[0].pid;
            assert_eq!(pid, *expected);
        }
    }

    #[test]
    fn nack_check_forward_at_boundary() {
        let mut reg = NackRegister::new(None);
        for i in 2996..=3003 {
            reg.update(i.into());
        }

        assert!(
            reg.nack_reports(Instant::now(), &NackPolicy::STR0M)
                .is_none()
        );
        let active = reg.active.clone().expect("nack range");
        assert_eq!(*active.start, 3003);

        for i in 3004..=3008 {
            reg.update(i.into());
        }

        let report = reg
            .nack_reports(Instant::now(), &NackPolicy::STR0M)
            .map(Vec::from_iter);
        assert!(report.is_none(), "Expected empty NACKs got {:?}", report);
        let active = reg.active.clone().expect("nack range");
        assert_eq!(*active.start, 3008);
    }

    #[test]
    fn nack_check_forward_at_u16_boundary() {
        let mut reg = NackRegister::new(None);
        for i in 65500..=65534 {
            reg.update(i.into());
        }
        assert!(
            reg.nack_reports(Instant::now(), &NackPolicy::STR0M)
                .is_none()
        );
        let active = reg.active.clone().expect("nack range");
        assert_eq!(*active.start, 65534);

        for i in 65536..=65566 {
            reg.update(i.into());
        }

        assert!(
            reg.nack_reports(Instant::now(), &NackPolicy::STR0M)
                .is_some()
        );
        let active = reg.active.clone().expect("nack range");
        assert_eq!(*active.start, 65535);

        for i in 65567..=65666 {
            reg.update(i.into());
        }

        reg.update(65535.into());

        assert!(
            reg.nack_reports(Instant::now(), &NackPolicy::STR0M)
                .is_none()
        );
        let active = reg.active.clone().expect("nack range");
        assert_eq!(*active.start, 65666);
    }

    #[test]
    fn nack_reports_on_boundaries() {
        let mut reg = NackRegister::new(None);

        for i in 0..=20 {
            // gap must be at least 17 packets to separate the reports.
            if i == 2 || i == 19 {
                continue;
            }
            reg.update(i.into());
        }

        let reports: Vec<_> = reg
            .nack_reports(Instant::now(), &NackPolicy::STR0M)
            .expect("should generate reports")
            .flat_map(|nack| nack.reports)
            .collect();

        assert_eq!(reports.len(), 2, "Should have found two NACK entries");
        assert_eq!(reports[0].pid, 2, "First missing packet should be 2");
        assert_eq!(
            reports[0].blp, 0,
            "No missing packets in blp bits following 2"
        );
        assert_eq!(reports[1].pid, 19, "Second missing packet should be 19");
        assert_eq!(
            reports[1].blp, 0,
            "No missing packets in blp bits following 19"
        );
    }

    #[test]
    fn a_chrome_like_policy_nacks_once_per_round_trip_up_to_ten_times() {
        let mut reg = NackRegister::new(None);
        for seq in [10, 11, 13] {
            reg.update(seq.into());
        }
        let policy = NackPolicy::chrome_like(Duration::from_millis(100));
        let start = Instant::now();
        let mut nacked = 0;
        // Rounds every 33 ms for 2 s: seq 12 is NACKed on the first, then
        // every 100 ms or more, 10 times in all.
        let mut last: Option<Instant> = None;
        for round in 0..60u64 {
            let now = start + Duration::from_millis(round * 33);
            if let Some(reports) = reg.nack_reports(now, &policy) {
                let entries: Vec<_> = reports.flat_map(|n| n.reports.into_iter()).collect();
                assert_eq!(entries.len(), 1);
                if let Some(at) = last {
                    assert!(now - at >= Duration::from_millis(100), "round {round}");
                }
                last = Some(now);
                nacked += 1;
            }
        }
        assert_eq!(nacked, 10);
    }

    #[test]
    fn the_default_policy_nacks_every_round_up_to_five_times() {
        let mut reg = NackRegister::new(None);
        for seq in [10, 11, 13] {
            reg.update(seq.into());
        }
        let start = Instant::now();
        let nacked = (0..20u64)
            .filter(|round| {
                let now = start + Duration::from_millis(round * 33);
                reg.nack_reports(now, &NackPolicy::STR0M).is_some()
            })
            .count();
        assert_eq!(nacked, 5);
    }

    /// Every sequence number a NACK report asks for, its bitmask unfolded.
    fn nacked_seqs(reg: &mut NackRegister, now: Instant, policy: &NackPolicy) -> Vec<u64> {
        let Some(reports) = reg.nack_reports(now, policy) else {
            return Vec::new();
        };
        let mut seqs = Vec::new();
        for entry in reports.flat_map(|n| n.reports.into_iter()) {
            seqs.push(u64::from(entry.pid));
            for bit in 0..16u64 {
                if entry.blp & (1 << bit) != 0 {
                    seqs.push(u64::from(entry.pid) + 1 + bit);
                }
            }
        }
        seqs
    }

    /// P1-54b: at 40 Mbit/s a retransmission comes back hundreds of packets
    /// after the loss, well past the last 100 sequence numbers.
    #[test]
    fn a_missing_packet_stays_nacked_and_accepted_past_100_packets() {
        let mut reg = NackRegister::new(None);
        let start = Instant::now();
        reg.update(10.into());
        // 11 is lost, then 300 packets arrive, 80 ms at 40 Mbit/s.
        for seq in 12..=311u64 {
            reg.update(seq.into());
        }
        let now = start + Duration::from_millis(80);
        assert_eq!(nacked_seqs(&mut reg, now, &NackPolicy::STR0M), [11]);
        assert!(reg.accepts(11.into()));
        assert!(reg.update(11.into()), "the late retransmission is new");
        assert!(!reg.accepts(11.into()));
        assert!(!reg.update(11.into()), "and only once");
    }

    /// P1-54b: a burst of loss is NACKed up to 1000 packets, the most recent.
    #[test]
    fn a_long_burst_of_loss_is_nacked_up_to_1000_packets() {
        let mut reg = NackRegister::new(None);
        reg.update(0.into());
        reg.update(2001.into());
        let seqs = nacked_seqs(&mut reg, Instant::now(), &NackPolicy::STR0M);
        assert_eq!(seqs.len(), 1000);
        assert_eq!(seqs.first(), Some(&1001));
        assert_eq!(seqs.last(), Some(&2000));
        assert!(!reg.accepts(1000.into()), "given up, beyond 1000 missing");
        assert!(reg.accepts(1001.into()));
    }

    /// P1-54b: a jump of 16 384 sequence numbers or more is a discontinuity,
    /// not a loss to repair.
    #[test]
    fn a_jump_of_16384_or_more_is_not_nacked() {
        let mut reg = NackRegister::new(None);
        reg.update(0.into());
        reg.update(20_000.into());
        assert!(nacked_seqs(&mut reg, Instant::now(), &NackPolicy::STR0M).is_empty());
        assert!(!reg.accepts(19_999.into()));
    }
}
