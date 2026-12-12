use crate::rtp::Ssrc;

use super::RtcpType;
use super::{FeedbackMessageType, RtcpHeader, RtcpPacket, TransportType};

/// The largest bitrate a TMMBR item can say: a 17-bit mantissa under a 6-bit
/// exponent.
const MANTISSA_MAX: u64 = 0x1_FFFF;
const EXP_MAX: u32 = 63;

/*
    Temporary Maximum Media Stream Bit Rate Request (RFC 5104, 4.2.1).

    0                   1                   2                   3
    0 1 2 3 4 5 6 7 8 9 0 1 2 3 4 5 6 7 8 9 0 1 2 3 4 5 6 7 8 9 0 1
    +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
    |V=2|P|  FMT=3  |   PT=205      |             length            |
    +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
    |                  SSRC of packet sender                        |
    +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
    |                  SSRC of media source (unused, 0)             |
    +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
    |                              SSRC                             |
    +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
    | MxTBR Exp |  MxTBR Mantissa                 |Measured Overhead|
    +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
*/

/// A Temporary Maximum Media Stream Bit Rate Request (RFC 5104): asks the
/// sender of `ssrc` to send at most `bitrate` bits/s on it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Tmmbr {
    /// SSRC of the packet sender.
    pub sender_ssrc: Ssrc,
    /// The media stream the request applies to.
    pub ssrc: Ssrc,
    /// The maximum bitrate asked, bits/s.
    pub bitrate: u64,
    /// The per-packet overhead the bitrate counts, bytes (9 bits).
    pub overhead: u16,
}

impl RtcpPacket for Tmmbr {
    fn header(&self) -> RtcpHeader {
        RtcpHeader {
            rtcp_type: RtcpType::TransportLayerFeedback,
            feedback_message_type: FeedbackMessageType::TransportFeedback(TransportType::Tmmbr),
            words_less_one: (self.length_words() - 1) as u16,
        }
    }

    fn length_words(&self) -> usize {
        // header, sender ssrc, media ssrc, one FCI entry of two words
        1 + 2 + 2
    }

    fn write_to(&self, buf: &mut [u8]) -> usize {
        let mut mantissa = self.bitrate;
        let mut exp = 0u32;
        while mantissa > MANTISSA_MAX && exp < EXP_MAX {
            mantissa >>= 1;
            exp += 1;
        }
        let mantissa = mantissa.min(MANTISSA_MAX) as u32;
        let overhead = u32::from(self.overhead.min(0x1FF));
        let word = (exp << 26) | (mantissa << 9) | overhead;

        self.header().write_to(&mut buf[..4]);
        buf[4..8].copy_from_slice(&self.sender_ssrc.to_be_bytes());
        buf[8..12].copy_from_slice(&[0; 4]);
        buf[12..16].copy_from_slice(&self.ssrc.to_be_bytes());
        buf[16..20].copy_from_slice(&word.to_be_bytes());
        20
    }
}

impl<'a> TryFrom<&'a [u8]> for Tmmbr {
    type Error = &'static str;

    /// The first FCI entry of a TMMBR, the header taken off.
    fn try_from(buf: &'a [u8]) -> Result<Self, Self::Error> {
        if buf.len() < 16 {
            return Err("Tmmbr less than 16 bytes");
        }
        let sender_ssrc = u32::from_be_bytes([buf[0], buf[1], buf[2], buf[3]]).into();
        let ssrc = u32::from_be_bytes([buf[8], buf[9], buf[10], buf[11]]).into();
        let word = u32::from_be_bytes([buf[12], buf[13], buf[14], buf[15]]);
        let exp = word >> 26;
        let mantissa = u64::from((word >> 9) & 0x1_FFFF);
        let overhead = (word & 0x1FF) as u16;
        let bitrate = mantissa.checked_shl(exp).ok_or("Tmmbr bitrate overflows")?;
        Ok(Tmmbr {
            sender_ssrc,
            ssrc,
            bitrate,
            overhead,
        })
    }
}

#[cfg(test)]
mod test {
    use super::*;

    fn roundtrip(bitrate: u64) -> Tmmbr {
        let tmmbr = Tmmbr {
            sender_ssrc: 1.into(),
            ssrc: 0x1234_5678.into(),
            bitrate,
            overhead: 40,
        };
        let mut buf = [0u8; 20];
        assert_eq!(tmmbr.write_to(&mut buf), 20);
        // FMT 3, PT 205, length 4 (five words less one).
        assert_eq!(buf[..4], [0x83, 205, 0, 4]);
        Tmmbr::try_from(&buf[4..]).expect("parses")
    }

    #[test]
    fn a_small_bitrate_is_exact() {
        let back = roundtrip(100_000);
        assert_eq!(back.bitrate, 100_000);
        assert_eq!(back.ssrc, 0x1234_5678.into());
        assert_eq!(back.sender_ssrc, 1.into());
        assert_eq!(back.overhead, 40);
    }

    #[test]
    fn a_large_bitrate_is_rounded_down_within_a_mantissa_step() {
        for bitrate in [1_234_567u64, 2_500_000, 40_000_000] {
            let back = roundtrip(bitrate).bitrate;
            assert!(back <= bitrate, "{back} over {bitrate}");
            assert!(back * 100_000 >= bitrate * 99_998, "{back} for {bitrate}");
        }
    }
}
