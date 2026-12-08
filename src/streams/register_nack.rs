use std::collections::VecDeque;
use std::time::{Duration, Instant};

use crate::rtp_::{Nack, NackEntry, ReportList, SeqNo};

/// Missing packets tracked for NACK at most: the most recent are kept.
/// libwebrtc's `kMaxNackPackets`.
const MAX_MISSING: usize = 1_000;

/// How far behind the highest sequence number a missing packet is still
/// tracked. A forward jump this long or longer is a discontinuity, not a
/// loss to repair.
const MAX_SEQ_AGE: u64 = 16_384;

/// The target of the journal of a receiver's NACKs (P1-71c, Ilimo): a debug
/// line per NACK sent, per packet arriving after its NACKs, per packet given
/// up.
const JOURNAL: &str = "str0m::nack_rx";

/// How long a missing packet is NACKed and accepted, by default.
pub const DEFAULT_NACK_WINDOW: Duration = Duration::from_secs(1);

/// The max number of NACKs we perform for a single packet, by default.
const MAX_NACKS: u8 = 5;

/// How a receiver NACKs a missing packet.
///
/// NACKs go out in rounds, at most every 33 ms. A packet still missing is
/// NACKed again in a later round once `retry_interval` has passed since its
/// last NACK, up to `max_nacks` times. It is tracked, and accepted when it
/// arrives late, for `window` after it went missing, and for as long as it
/// still has NACKs to send.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NackPolicy {
    /// NACKs of one packet, at most.
    pub max_nacks: u8,
    /// Time between two NACKs of one packet, at least.
    pub retry_interval: Duration,
    /// How long a missing packet is tracked, at least.
    pub window: Duration,
}

impl NackPolicy {
    /// str0m's: every round, up to 5 times, tracked for 1 s.
    pub const STR0M: NackPolicy = NackPolicy {
        max_nacks: MAX_NACKS,
        retry_interval: Duration::ZERO,
        window: DEFAULT_NACK_WINDOW,
    };

    /// Close to libwebrtc's: once per round trip, up to 10 times, tracked for
    /// 1 s or 3 round trips, whichever is longer.
    pub const fn chrome_like(rtt: Duration) -> NackPolicy {
        let three_rtt = rtt.saturating_mul(3);
        NackPolicy {
            max_nacks: 10,
            retry_interval: rtt,
            window: if three_rtt.as_nanos() > DEFAULT_NACK_WINDOW.as_nanos() {
                three_rtt
            } else {
                DEFAULT_NACK_WINDOW
            },
        }
    }
}

impl Default for NackPolicy {
    fn default() -> Self {
        Self::STR0M
    }
}

/// A packet below the highest sequence number that has not arrived.
#[derive(Debug, Clone, Copy)]
struct Missing {
    seq: SeqNo,
    /// The first NACK round that saw it missing.
    since: Option<Instant>,
    nack_count: u8,
    last_nack: Option<Instant>,
}

impl Missing {
    fn new(seq: SeqNo) -> Self {
        Missing {
            seq,
            since: None,
            nack_count: 0,
            last_nack: None,
        }
    }

    fn needs_nack(&self, now: Instant, policy: &NackPolicy) -> bool {
        self.nack_count < policy.max_nacks
            && self
                .last_nack
                .is_none_or(|at| now.saturating_duration_since(at) >= policy.retry_interval)
    }

    fn nacked(&mut self, now: Instant) {
        self.nack_count += 1;
        self.last_nack = Some(now);
    }

    /// Past the window and done with its NACKs, with a retry interval left
    /// for the answer to the last one.
    fn expired(&self, now: Instant, policy: &NackPolicy) -> bool {
        let Some(since) = self.since else {
            return false;
        };
        if now.saturating_duration_since(since) <= policy.window {
            return false;
        }
        let done = self.nack_count >= policy.max_nacks;
        let answered = self
            .last_nack
            .is_none_or(|at| now.saturating_duration_since(at) >= policy.retry_interval);
        done && answered
    }
}

/// The packets a receive stream misses, for its NACKs (P1-54b).
///
/// Only missing packets are kept, in sequence order, at most [`MAX_MISSING`]
/// and none more than [`MAX_SEQ_AGE`] behind the highest sequence number. A
/// packet at or below the highest one is new only while it is still missing:
/// a late packet or a retransmission is accepted as long as the policy's
/// window keeps it, however many packets came since.
#[derive(Debug)]
pub struct NackRegister {
    /// Highest sequence number received.
    max: Option<SeqNo>,
    /// Missing packets, in sequence order.
    missing: VecDeque<Missing>,
    /// The stream's SSRC, for the journal.
    ssrc: u32,
}

struct NackIterator<'a> {
    missing: std::collections::vec_deque::IterMut<'a, Missing>,
    pending: Option<&'a mut Missing>,
    now: Instant,
    policy: NackPolicy,
    ssrc: u32,
}

/// Journals a NACK of `m`, just counted.
fn journal_nack(ssrc: u32, m: &Missing) {
    debug!(
        target: JOURNAL,
        ssrc,
        seq_no = *m.seq,
        attempt = m.nack_count,
        "nack sent"
    );
}

/// Journals `m` given up, for `why`.
fn journal_given_up(ssrc: u32, m: &Missing, why: &'static str) {
    debug!(
        target: JOURNAL,
        ssrc,
        seq_no = *m.seq,
        nacks = m.nack_count,
        why,
        "missing packet given up"
    );
}

impl<'a> Iterator for NackIterator<'a> {
    type Item = NackEntry;

    fn next(&mut self) -> Option<Self::Item> {
        let (now, policy, ssrc) = (self.now, self.policy, self.ssrc);
        let first = match self.pending.take() {
            Some(m) => m,
            None => self.missing.find(|m| m.needs_nack(now, &policy))?,
        };
        first.nacked(now);
        journal_nack(ssrc, first);
        let pid = *first.seq;
        let mut entry = NackEntry {
            pid: pid as u16,
            blp: 0,
        };
        for m in self.missing.by_ref() {
            if !m.needs_nack(now, &policy) {
                continue;
            }
            let offset = *m.seq - pid;
            if offset > 16 {
                self.pending = Some(m);
                break;
            }
            m.nacked(now);
            journal_nack(ssrc, m);
            entry.blp |= 1 << (offset - 1);
        }
        Some(entry)
    }
}

impl NackRegister {
    /// Creates a new register.
    ///
    /// The max_seq_no is to provide a starting point for ROC calculations.
    pub fn new(max_seq_no: Option<SeqNo>) -> Self {
        NackRegister {
            max: max_seq_no,
            missing: VecDeque::new(),
            ssrc: 0,
        }
    }

    /// Names the stream in the journal.
    pub fn set_ssrc(&mut self, ssrc: u32) {
        self.ssrc = ssrc;
    }

    /// The stream named in the journal.
    pub fn ssrc(&self) -> u32 {
        self.ssrc
    }

    fn missing_index(&self, seq: SeqNo) -> Result<usize, usize> {
        self.missing.binary_search_by_key(&seq, |m| m.seq)
    }

    pub fn accepts(&self, seq: SeqNo) -> bool {
        let Some(max) = self.max else {
            // if we don't have initialized, we do want the first packet.
            return true;
        };
        seq > max || self.missing_index(seq).is_ok()
    }

    pub fn update(&mut self, seq: SeqNo) -> bool {
        self.update_at(seq, None)
    }

    /// [`Self::update`] for a packet that arrived `now`: a missing packet
    /// arriving after its NACKs is journaled with how long after the first.
    pub fn update_at(&mut self, seq: SeqNo, now: Option<Instant>) -> bool {
        let Some(max) = self.max else {
            // automatically pick up the first seq number
            self.max = Some(seq);
            return true;
        };

        if seq <= max {
            // A late packet or a retransmission is new while it is missing.
            return match self.missing_index(seq) {
                Ok(i) => {
                    if let Some(m) = self.missing.remove(i)
                        && m.nack_count > 0
                    {
                        let after = now
                            .zip(m.since)
                            .map(|(now, since)| now.saturating_duration_since(since).as_millis());
                        debug!(
                            target: JOURNAL,
                            ssrc = self.ssrc,
                            seq_no = *m.seq,
                            nacks = m.nack_count,
                            after_first_nack_ms = after,
                            "missing packet repaired"
                        );
                    }
                    true
                }
                Err(_) => false,
            };
        }

        let gap = *seq - *max - 1;
        if gap >= MAX_SEQ_AGE {
            // A discontinuity: nothing before it is worth repairing.
            if !self.missing.is_empty() {
                trace!(
                    "Seq no jump of {}, {} missing given up",
                    gap,
                    self.missing.len()
                );
            }
            for m in &self.missing {
                journal_given_up(self.ssrc, m, "seq_jump");
            }
            self.missing.clear();
        } else {
            let first = (*seq).saturating_sub(MAX_MISSING as u64).max(*max + 1);
            self.missing
                .extend((first..*seq).map(|s| Missing::new(s.into())));
        }
        self.max = Some(seq);

        // The most recent MAX_MISSING, none older than MAX_SEQ_AGE.
        let oldest = (*seq).saturating_sub(MAX_SEQ_AGE);
        while let Some(m) = self.missing.front() {
            if self.missing.len() <= MAX_MISSING && *m.seq >= oldest {
                break;
            }
            trace!("Seq no {} missing after {} attempts", m.seq, m.nack_count);
            journal_given_up(self.ssrc, m, "too_old");
            self.missing.pop_front();
        }

        true
    }

    pub fn max_seq(&self) -> Option<SeqNo> {
        self.max
    }

    /// Create a new nack report
    ///
    /// This modifies the state as it counts how many times packets have been nacked,
    /// and gives up on the missing packets the policy no longer keeps.
    pub fn nack_reports(
        &mut self,
        now: Instant,
        policy: &NackPolicy,
    ) -> Option<impl Iterator<Item = Nack>> {
        let ssrc = self.ssrc;
        for m in self.missing.iter_mut() {
            m.since.get_or_insert(now);
        }
        self.missing.retain(|m| {
            let expired = m.expired(now, policy);
            if expired {
                trace!("Seq no {} missing after {} attempts", m.seq, m.nack_count);
                journal_given_up(ssrc, m, "window");
            }
            !expired
        });
        if !self.missing.iter().any(|m| m.needs_nack(now, policy)) {
            return None;
        }

        Some(
            ReportList::lists_from_iter(NackIterator {
                missing: self.missing.iter_mut(),
                pending: None,
                now,
                policy: *policy,
                ssrc,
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

    /// The first missing packet, or the highest sequence number when none is.
    #[cfg(test)]
    fn window_start(&self) -> Option<SeqNo> {
        self.missing.front().map(|m| m.seq).or(self.max)
    }
}

#[cfg(test)]
mod test {

    use std::time::{Duration, Instant};

    use super::{NackPolicy, NackRegister};

    /// A writer the test reads back.
    #[derive(Clone, Default)]
    struct Journal(std::sync::Arc<std::sync::Mutex<Vec<u8>>>);

    impl std::io::Write for Journal {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            if let Ok(mut journal) = self.0.lock() {
                journal.extend_from_slice(buf);
            }
            Ok(buf.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    /// P1-71c (Ilimo): a receiver's NACKs are journaled under their own
    /// target, `str0m::nack_rx`: a line per NACK sent, then one when the
    /// packet arrives after them, or when it is given up.
    #[test]
    fn nacks_repairs_and_give_ups_are_journaled() {
        let journal = Journal::default();
        let writer = journal.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_env_filter("str0m::nack_rx=debug")
            .with_ansi(false)
            .with_writer(move || writer.clone())
            .finish();
        tracing::subscriber::with_default(subscriber, || {
            let now = Instant::now();
            let policy = NackPolicy::STR0M;
            let mut reg = NackRegister::new(None);
            reg.set_ssrc(42);
            reg.update(10.into());
            reg.update(13.into()); // 11 and 12 missing
            let sent = reg
                .nack_reports(now, &policy)
                .map_or(0, |nacks| nacks.count());
            assert_eq!(sent, 1, "one NACK for both");
            reg.update_at(11.into(), Some(now + Duration::from_millis(40)));
            for round in 1..=4u32 {
                let at = now + Duration::from_millis(33) * round;
                let _ = reg.nack_reports(at, &policy).map(|nacks| nacks.count());
            }
            let _ = reg
                .nack_reports(now + Duration::from_secs(2), &policy)
                .map(|nacks| nacks.count());
        });
        let text = journal
            .0
            .lock()
            .map(|journal| String::from_utf8_lossy(&journal).into_owned())
            .unwrap_or_default();
        let lines: Vec<&str> = text.lines().collect();
        let has = |words: &[&str]| lines.iter().any(|l| words.iter().all(|w| l.contains(w)));
        assert!(
            has(&["nack sent", "ssrc=42", "seq_no=11", "attempt=1"]),
            "{text}"
        );
        assert!(
            has(&["nack sent", "ssrc=42", "seq_no=12", "attempt=5"]),
            "{text}"
        );
        assert!(
            has(&[
                "missing packet repaired",
                "seq_no=11",
                "nacks=1",
                "after_first_nack_ms=40"
            ]),
            "{text}"
        );
        assert!(
            has(&["missing packet given up", "seq_no=12", "nacks=5"]),
            "{text}"
        );
        assert_eq!(
            lines.iter().filter(|l| l.contains("repaired")).count(),
            1,
            "{text}"
        );
        assert!(lines.iter().all(|l| l.contains("str0m::nack_rx")), "{text}");
    }

    /// `update(seq)` says new or not, and the window then starts at `start`:
    /// the first missing packet, or the highest one when none is.
    fn assert_update(reg: &mut NackRegister, seq: u64, expect_new: bool, start: u64) {
        assert_eq!(
            reg.update(seq.into()),
            expect_new,
            "seq {} was expected to{} be new",
            seq,
            if expect_new { "" } else { " NOT" }
        );
        assert!(!reg.accepts(seq.into()), "seq {seq} is no longer accepted");
        assert_eq!(reg.window_start(), Some(start.into()), "after seq {seq}");
    }

    #[test]
    fn missing_packets_stay_in_the_window() {
        let mut reg = NackRegister::new(None);

        assert!(reg.accepts(10.into()));
        assert_update(&mut reg, 10, true, 10);

        // a packet before the first one is ignored
        assert!(!reg.accepts(9.into()));
        assert_update(&mut reg, 9, false, 10);

        // duped packet
        assert_update(&mut reg, 10, false, 10);

        // future packets accepted, the ones skipped missing
        assert!(reg.accepts(110.into()));
        assert_update(&mut reg, 110, true, 11);
        assert_update(&mut reg, 112, true, 11);

        // 11 stays missing past 100 packets (P1-54b)
        assert!(reg.accepts(11.into()));
        assert!(reg.accepts(111.into()));

        // an older packet received within the window
        assert_update(&mut reg, 13, true, 11);
        assert_update(&mut reg, 11, true, 12);
        assert_update(&mut reg, 12, true, 14);
        assert_update(&mut reg, 12, false, 14);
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
        assert_eq!(reg.window_start(), Some(105.into()));

        for i in &[
            106, 108, 109, 110, 111, 112, 113, 114, 115, //
        ] {
            reg.update((*i).into());
        }
        assert!(
            reg.nack_reports(Instant::now(), &NackPolicy::STR0M)
                .is_some()
        );
        assert_eq!(reg.window_start(), Some(107.into()));

        reg.update(107.into()); // Got 107 via RTX

        let nacks = reg
            .nack_reports(Instant::now(), &NackPolicy::STR0M)
            .map(Vec::from_iter);
        assert!(
            nacks.is_none(),
            "Expected no NACKs to be generated after repairing the stream, got {nacks:?}"
        );
        assert_eq!(reg.window_start(), Some(115.into()));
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
        assert_eq!(reg.window_start(), Some(115.into()));

        for i in 116..3106 {
            reg.update(i.into());
        }
        assert_eq!(reg.window_start(), Some(3105.into()));

        for i in &[3106, 3108, 3109, 3110, 3111, 3112, 3113, 3114, 3115] {
            reg.update((*i).into()); // Missing at postion 107 again
        }

        assert_eq!(reg.window_start(), Some(3107.into()));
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
        assert_eq!(reg.window_start(), Some(3003.into()));

        for i in 3004..=3008 {
            reg.update(i.into());
        }

        let report = reg
            .nack_reports(Instant::now(), &NackPolicy::STR0M)
            .map(Vec::from_iter);
        assert!(report.is_none(), "Expected empty NACKs got {:?}", report);
        assert_eq!(reg.window_start(), Some(3008.into()));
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
        assert_eq!(reg.window_start(), Some(65534.into()));

        for i in 65536..=65566 {
            reg.update(i.into());
        }

        assert!(
            reg.nack_reports(Instant::now(), &NackPolicy::STR0M)
                .is_some()
        );
        assert_eq!(reg.window_start(), Some(65535.into()));

        for i in 65567..=65666 {
            reg.update(i.into());
        }

        reg.update(65535.into());

        assert!(
            reg.nack_reports(Instant::now(), &NackPolicy::STR0M)
                .is_none()
        );
        assert_eq!(reg.window_start(), Some(65666.into()));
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
