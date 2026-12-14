//! Skips the PING commands of ZMTP 3.1 heartbeats (https://rfc.zeromq.org/spec/37/) in what a
//! peer sends to a socket that never reads its peers' messages. libzmq sends a PING at every
//! heartbeat interval once `ZMQ_HEARTBEAT_IVL` is set, to a peer of any socket type. Anything else
//! such a peer sends breaks the protocol of a socket that only sends, and this module tells it
//! apart from a frame's header, before it holds any of the frame's body.

use super::framed_write::{LONG, MAX_FRAME_HEADER, SHORT_FRAME_HEADER};

use futures_io::AsyncRead;
use futures_util::AsyncReadExt;

use std::fmt::{self, Display};
use std::io;

/// ZMTP 3.0's flag on a command frame.
const COMMAND: u8 = 0b0000_0100;
/// The name of the PING command.
const PING: &[u8] = b"PING";
/// The fewest bytes of a PING command's body: the length of its name, the name and a 2-byte TTL.
const MIN_PING_BODY: usize = 1 + PING.len() + 2;
/// The most bytes of context ZMTP 3.1 lets a PING command carry after its TTL.
const MAX_PING_CONTEXT: usize = 16;
/// The most bytes of a PING command's body.
const MAX_PING_BODY: usize = MIN_PING_BODY + MAX_PING_CONTEXT;
/// The most bytes of a PING command frame: the longest frame header and the longest body.
const MAX_PING_FRAME: usize = MAX_FRAME_HEADER + MAX_PING_BODY;

/// What the next frame a peer sent is, as far as its first bytes tell.
#[derive(Debug, PartialEq, Eq)]
enum NextFrame {
    /// A whole PING command, this many bytes long.
    Ping(usize),
    /// The start of a frame that can still be a PING command, which needs more bytes.
    Incomplete,
    /// A frame that is not a PING command: a message, another command, or a PING that breaks
    /// ZMTP 3.1.
    Other,
}

impl NextFrame {
    /// Reads the frame that `bytes` start with. A frame is told apart as soon as its flags or
    /// its length rule out a PING command, so a frame is `Incomplete` only while it is shorter
    /// than [`MAX_PING_FRAME`].
    fn of(bytes: &[u8]) -> Self {
        let header = match bytes.first() {
            None => return Self::Incomplete,
            Some(&COMMAND) => SHORT_FRAME_HEADER,
            Some(&flags) if flags == COMMAND | LONG => MAX_FRAME_HEADER,
            // A message frame, or a frame with the MORE flag or a reserved flag, which no
            // command has.
            Some(_) => return Self::Other,
        };
        let body_len = match bytes.get(1..header) {
            None => return Self::Incomplete,
            Some([short]) => u64::from(*short),
            Some(long) => u64::from_be_bytes(
                long.try_into()
                    .expect("an 8-byte length follows the flags of a long frame"),
            ),
        };
        if body_len < MIN_PING_BODY as u64 || body_len > MAX_PING_BODY as u64 {
            return Self::Other;
        }
        // At most MAX_PING_BODY, so it fits a usize.
        let frame_len = header + body_len as usize;
        let body = match bytes.get(header..frame_len) {
            None => return Self::Incomplete,
            Some(body) => body,
        };
        if body[0] as usize == PING.len() && &body[1..1 + PING.len()] == PING {
            Self::Ping(frame_len)
        } else {
            Self::Other
        }
    }
}

/// Why a socket that only sends stopped reading a peer's connection.
#[derive(Debug)]
pub(crate) enum PeerInputEnd {
    /// The peer closed its connection.
    Closed,
    /// Reading the connection failed.
    Failed(io::Error),
    /// The peer sent something other than a PING command.
    NotPing,
}

impl Display for PeerInputEnd {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Closed => f.write_str("closed its connection"),
            Self::Failed(error) => write!(f, "could not be read: {}", error),
            Self::NotPing => {
                f.write_str("sent something other than a PING command to a socket that only sends")
            }
        }
    }
}

/// Skips the PING commands a peer sends to a socket that only sends, once the peer's handshake is
/// done. It holds the start of at most one PING command frame, never more than
/// [`MAX_PING_FRAME`] bytes.
pub(crate) struct PingSkipper {
    pending: [u8; MAX_PING_FRAME],
    filled: usize,
}

impl PingSkipper {
    /// Starts with `sent_after_handshake`, the bytes the peer sent right after its handshake that
    /// were read along with it. Fails if they hold anything but PING commands.
    pub(crate) fn after_handshake(sent_after_handshake: &[u8]) -> Result<Self, PeerInputEnd> {
        let mut rest = sent_after_handshake;
        loop {
            match NextFrame::of(rest) {
                NextFrame::Ping(len) => rest = &rest[len..],
                NextFrame::Incomplete => break,
                NextFrame::Other => return Err(PeerInputEnd::NotPing),
            }
        }
        // An incomplete frame is shorter than MAX_PING_FRAME.
        let mut pending = [0u8; MAX_PING_FRAME];
        pending[..rest.len()].copy_from_slice(rest);
        Ok(Self {
            pending,
            filled: rest.len(),
        })
    }

    /// Reads the peer's connection and skips every PING command, until the peer sends anything
    /// else, closes the connection, or the read fails.
    pub(crate) async fn skip<R>(mut self, read: &mut R) -> PeerInputEnd
    where
        R: AsyncRead + Unpin + ?Sized,
    {
        loop {
            match NextFrame::of(&self.pending[..self.filled]) {
                NextFrame::Ping(len) => {
                    self.pending.copy_within(len..self.filled, 0);
                    self.filled -= len;
                }
                NextFrame::Other => return PeerInputEnd::NotPing,
                NextFrame::Incomplete => {
                    // An incomplete frame is shorter than MAX_PING_FRAME, so there is room to
                    // read into.
                    debug_assert!(self.filled < MAX_PING_FRAME);
                    match read.read(&mut self.pending[self.filled..]).await {
                        Ok(0) => return PeerInputEnd::Closed,
                        Ok(read) => self.filled += read,
                        Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                        Err(error) => return PeerInputEnd::Failed(error),
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use futures_util::io::Cursor;
    use futures_util::FutureExt;

    /// A PING command frame with a 1-byte length.
    fn ping(ttl: u16, context: &[u8]) -> Vec<u8> {
        let mut frame = vec![COMMAND, (MIN_PING_BODY + context.len()) as u8, 4];
        frame.extend_from_slice(PING);
        frame.extend_from_slice(&ttl.to_be_bytes());
        frame.extend_from_slice(context);
        frame
    }

    /// A PING command frame with an 8-byte length.
    fn long_ping(ttl: u16, context: &[u8]) -> Vec<u8> {
        let short = ping(ttl, context);
        let mut frame = vec![COMMAND | LONG];
        frame.extend_from_slice(&((short.len() - SHORT_FRAME_HEADER) as u64).to_be_bytes());
        frame.extend_from_slice(&short[SHORT_FRAME_HEADER..]);
        frame
    }

    /// A command frame named `name` whose body carries `data` after the name.
    fn command(name: &[u8], data: &[u8]) -> Vec<u8> {
        let mut frame = vec![
            COMMAND,
            (1 + name.len() + data.len()) as u8,
            name.len() as u8,
        ];
        frame.extend_from_slice(name);
        frame.extend_from_slice(data);
        frame
    }

    #[test]
    fn a_ping_as_libzmq_sends_it_is_a_ping() {
        // libzmq's PING: "\x04PING" and a TTL of 2 bytes, in a command frame of 7 bytes.
        let frame = [COMMAND, 7, 4, b'P', b'I', b'N', b'G', 0, 10];

        assert_eq!(NextFrame::of(&frame), NextFrame::Ping(9));
    }

    #[test]
    fn a_ping_with_any_context_zmtp_3_1_allows_is_a_ping() {
        for context_len in 0..=MAX_PING_CONTEXT {
            let context = vec![7u8; context_len];
            for frame in [ping(1, &context), long_ping(1, &context)] {
                assert_eq!(NextFrame::of(&frame), NextFrame::Ping(frame.len()));
            }
        }
        assert_eq!(long_ping(1, &[7u8; MAX_PING_CONTEXT]).len(), MAX_PING_FRAME);
    }

    #[test]
    fn every_start_of_a_ping_is_incomplete() {
        for frame in [ping(1, b"context"), long_ping(1, b"context")] {
            for len in 0..frame.len() {
                assert_eq!(NextFrame::of(&frame[..len]), NextFrame::Incomplete);
            }
        }
    }

    #[test]
    fn a_ping_followed_by_more_bytes_is_a_ping_of_its_own_length() {
        let mut bytes = ping(1, &[]);
        let first = bytes.len();
        bytes.extend_from_slice(&[0, 0]);

        assert_eq!(NextFrame::of(&bytes), NextFrame::Ping(first));
    }

    #[test]
    fn a_frame_that_cannot_be_a_ping_is_told_apart_from_its_header() {
        let frames: [&[u8]; 6] = [
            // A message frame, with a 1-byte and with an 8-byte length.
            &[0b0000_0000],
            &[0b0000_0010],
            // A command frame with the MORE flag, and one with a reserved flag.
            &[COMMAND | 0b0000_0001],
            &[COMMAND | 0b1000_0000],
            // A command frame too long for a PING, with a 1-byte and with an 8-byte length.
            &[COMMAND, (MAX_PING_BODY + 1) as u8],
            &[COMMAND | LONG, 0, 0, 0, 1, 0, 0, 0, 0],
        ];
        for frame in frames {
            assert_eq!(NextFrame::of(frame), NextFrame::Other, "{:?}", frame);
        }
    }

    #[test]
    fn a_command_that_is_not_a_well_formed_ping_is_another_frame() {
        let frames = [
            command(b"PONG", b"context"),
            command(b"READY", &[]),
            command(b"PINGS", &[0]),
            command(b"ping", &[0, 1]),
            // No TTL, and half of one.
            command(b"PING", &[]),
            command(b"PING", &[0]),
            // More context than ZMTP 3.1 allows.
            ping(1, &[7u8; MAX_PING_CONTEXT + 1]),
        ];
        for frame in frames {
            assert_eq!(NextFrame::of(&frame), NextFrame::Other, "{:?}", frame);
        }
    }

    #[test]
    fn a_ping_whose_name_length_lies_is_another_frame() {
        let mut frame = ping(1, b"xy");
        frame[2] = 6;

        assert_eq!(NextFrame::of(&frame), NextFrame::Other);
    }

    fn skip_all(sent_after_handshake: &[u8], later: &[u8]) -> PeerInputEnd {
        let skipper = match PingSkipper::after_handshake(sent_after_handshake) {
            Ok(skipper) => skipper,
            Err(end) => return end,
        };
        skipper
            .skip(&mut Cursor::new(later.to_vec()))
            .now_or_never()
            .expect("reading a cursor never waits")
    }

    #[test]
    fn a_peer_that_sends_only_pings_is_read_until_it_closes() {
        let mut after_handshake = ping(1, &[]);
        let second = long_ping(2, b"context");
        after_handshake.extend_from_slice(&second[..5]);
        let mut later = second[5..].to_vec();
        for context_len in 0..=MAX_PING_CONTEXT {
            later.extend_from_slice(&ping(3, &vec![1u8; context_len]));
        }

        assert!(matches!(
            skip_all(&after_handshake, &later),
            PeerInputEnd::Closed
        ));
    }

    #[test]
    fn a_peer_that_sends_a_message_after_pings_is_not_read_further() {
        let mut later = ping(1, &[]);
        later.extend_from_slice(&[0, 0]);

        assert!(matches!(skip_all(&[], &later), PeerInputEnd::NotPing));
    }

    #[test]
    fn a_handshake_followed_by_anything_but_pings_ends_at_once() {
        let mut after_handshake = ping(1, &[]);
        after_handshake.extend_from_slice(&command(b"PONG", &[]));

        assert!(matches!(
            PingSkipper::after_handshake(&after_handshake),
            Err(PeerInputEnd::NotPing)
        ));
    }

    #[test]
    fn a_peer_that_closes_inside_a_ping_has_closed() {
        let frame = ping(1, b"context");

        assert!(matches!(
            skip_all(&frame[..4], &frame[4..8]),
            PeerInputEnd::Closed
        ));
    }
}
