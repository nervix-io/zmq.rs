use super::command::ZmqCommand;
use super::error::CodecError;
use super::greeting::ZmqGreeting;
use super::Message;
use crate::{SocketOptions, ZmqMessage};

use asynchronous_codec::{Decoder, Encoder};
use bytes::{Buf, BufMut, Bytes, BytesMut};

use std::convert::TryFrom;

#[derive(Debug, Clone, Copy)]
struct Frame {
    command: bool,
    long: bool,
    more: bool,
}

#[derive(Debug)]
enum DecoderState {
    Greeting,
    FrameHeader,
    FrameLen(Frame),
    Frame(Frame),
}

#[derive(Debug)]
pub struct ZmqCodec {
    state: DecoderState,
    waiting_for: usize, // Number of bytes needed to decode frame
    // Needed to store incoming multipart message
    // This allows to encapsulate its processing inside codec and not expose
    // internal details to higher levels
    buffered_message: Option<ZmqMessage>,
    // The largest message a peer may send, as `SocketOptions::max_message_size` counts it. `None`
    // leaves messages unlimited.
    max_message_size: Option<usize>,
    // What the message being assembled counts so far against `max_message_size`.
    message_size: usize,
}

impl ZmqCodec {
    pub fn new() -> Self {
        Self {
            state: DecoderState::Greeting,
            waiting_for: 64, // len of the greeting frame
            buffered_message: None,
            max_message_size: None,
            message_size: 0,
        }
    }

    /// Holds every frame decoded from now on to `max_message_size`, as
    /// [`SocketOptions::max_message_size`] describes. `None` leaves messages unlimited.
    pub(crate) fn set_max_message_size(&mut self, max_message_size: Option<usize>) {
        self.max_message_size = max_message_size;
    }

    /// Admits a frame whose length its peer has just announced, before anything is reserved for
    /// it, and returns the number of bytes to wait for.
    ///
    /// A command frame stands alone, and a message frame adds to the message being assembled.
    /// Either counts its length and [`SocketOptions::FRAME_OVERHEAD`]. A frame that would take its
    /// message past the limit fails with [`CodecError::MessageTooLarge`].
    fn admit_frame(&mut self, frame: Frame, announced: u64) -> Result<usize, CodecError> {
        let limit = match self.max_message_size {
            Some(limit) => limit,
            None => return Ok(announced as usize),
        };
        let assembled = if frame.command { 0 } else { self.message_size };
        let size = (assembled as u64)
            .checked_add(SocketOptions::FRAME_OVERHEAD as u64)
            .and_then(|size| size.checked_add(announced));
        let size = match size {
            Some(size) if size <= limit as u64 => size,
            // A size beyond u64::MAX exceeds every limit, and u64::MAX is its lower bound.
            _ => {
                return Err(CodecError::MessageTooLarge {
                    size: size.unwrap_or(u64::MAX),
                    limit,
                })
            }
        };
        if !frame.command {
            // `size` is at most `limit`, so it fits a usize, and so does `announced` below it.
            self.message_size = size as usize;
        }
        Ok(announced as usize)
    }
}

impl Default for ZmqCodec {
    fn default() -> Self {
        Self::new()
    }
}

impl Decoder for ZmqCodec {
    type Error = CodecError;
    type Item = Message;

    fn decode(&mut self, src: &mut BytesMut) -> Result<Option<Self::Item>, Self::Error> {
        // One read can hold thousands of frames, so the decoder steps through its states in a
        // loop: its stack never depends on how many frames a peer sends at once.
        loop {
            if src.len() < self.waiting_for {
                src.reserve(self.waiting_for - src.len());
                return Ok(None);
            }
            match self.state {
                DecoderState::Greeting => {
                    if src[0] != 0xff {
                        return Err(CodecError::Decode("Bad first byte of greeting"));
                    }
                    self.state = DecoderState::FrameHeader;
                    self.waiting_for = 1;
                    return Ok(Some(Message::Greeting(ZmqGreeting::try_from(
                        src.split_to(64).freeze(),
                    )?)));
                }
                DecoderState::FrameHeader => {
                    let flags = src.get_u8();

                    let frame = Frame {
                        command: (flags & 0b0000_0100) != 0,
                        long: (flags & 0b0000_0010) != 0,
                        more: (flags & 0b0000_0001) != 0,
                    };
                    self.state = DecoderState::FrameLen(frame);
                    self.waiting_for = if frame.long { 8 } else { 1 };
                }
                DecoderState::FrameLen(frame) => {
                    let announced = if frame.long {
                        src.get_u64()
                    } else {
                        u64::from(src.get_u8())
                    };
                    self.waiting_for = self.admit_frame(frame, announced)?;
                    self.state = DecoderState::Frame(frame);
                }
                DecoderState::Frame(frame) => {
                    let data = src.split_to(self.waiting_for);
                    self.state = DecoderState::FrameHeader;
                    self.waiting_for = 1;
                    if frame.command {
                        return Ok(Some(Message::Command(ZmqCommand::try_from(data.freeze())?)));
                    }

                    // process incoming message frame
                    match &mut self.buffered_message {
                        Some(v) => v.push_back(data.freeze()),
                        None => self.buffered_message = Some(ZmqMessage::from(data.freeze())),
                    }

                    if !frame.more {
                        self.message_size = 0;
                        // Quoth the Raven “Nevermore.”
                        return Ok(Some(Message::Message(
                            self.buffered_message
                                .take()
                                .expect("Corrupted decoder state"),
                        )));
                    }
                }
            }
        }
    }
}

impl ZmqCodec {
    fn _encode_frame(&mut self, frame: &Bytes, dst: &mut BytesMut, more: bool) {
        let mut flags: u8 = 0;
        if more {
            flags |= 0b0000_0001;
        }
        let len = frame.len();
        if len > 255 {
            flags |= 0b0000_0010;
            dst.reserve(len + 9);
        } else {
            dst.reserve(len + 2);
        }
        dst.put_u8(flags);
        if len > 255 {
            dst.put_u64(len as u64);
        } else {
            dst.put_u8(len as u8);
        }
        dst.extend_from_slice(frame.as_ref());
    }
}

impl Encoder for ZmqCodec {
    type Error = CodecError;
    type Item<'a> = Message;

    fn encode(&mut self, message: Self::Item<'_>, dst: &mut BytesMut) -> Result<(), Self::Error> {
        match message {
            Message::Greeting(payload) => dst.unsplit(payload.into()),
            Message::Command(command) => dst.unsplit(command.into()),
            Message::Message(message) => {
                let last_element = message.len() - 1;
                for (idx, part) in message.iter().enumerate() {
                    self._encode_frame(part, dst, idx != last_element);
                }
            }
        }
        Ok(())
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    #[test]
    pub fn test_message_decode_1() {
        let data = "01093c4944537c4d53473e01403239386166316563653932306635373637656132393438376261363164643436613534636334313262653032303339316139653831636535633234383039653001cb7b226d73675f6964223a2236356336396230312d636634622d343563322d616165612d323263306365326531316533222c2273657373696f6e223a2230326462356631642d386535632d346464612d383064342d303337363835343465616138222c22757365726e616d65223a223c544f444f3e222c2264617465223a22323032312d31322d32395430343a35393a33392e3539333533372b30303a3030222c226d73675f74797065223a22657865637574655f7265706c79222c2276657273696f6e223a22352e33227d01c07b226d73675f6964223a223965303336313036373262393433393961343432316539373330333330326162222c2273657373696f6e223a226231323139393364663235613432643839376135653163383362306337616665222c22757365726e616d65223a22757365726e616d65222c2264617465223a22313937302d30312d30315430303a30303a30302b30303a3030222c226d73675f74797065223a22657865637574655f72657175657374222c2276657273696f6e223a22352e32227d01027b7d00467b22737461747573223a226f6b222c22657865637574696f6e5f636f756e74223a312c227061796c6f6164223a5b5d2c22757365725f65787072657373696f6e73223a7b7d7d";
        let hex_data = hex::decode(data).unwrap();
        let mut bytes = BytesMut::from(hex_data.as_slice());
        let mut codec = ZmqCodec::new();
        codec.waiting_for = 1;
        codec.state = DecoderState::FrameHeader;

        let message = codec
            .decode(&mut bytes)
            .expect("decode success")
            .expect("single message");
        dbg!(&message);
        match message {
            Message::Message(m) => {
                assert_eq!(6, m.into_vecdeque().len());
            }
            _ => panic!("wrong message type"),
        }
        assert_eq!(bytes.len(), 0);
    }

    #[test]
    pub fn test_message_decode_2() {
        let data = "01093c4944537c4d53473e01406139346435366530343438353335303831316561623063663730623464356366373933653431653838616330666339646263346562326238616136643635306601cb7b226d73675f6964223a2263383466623933372d333162662d346335622d386430392d386535633230633434333636222c2273657373696f6e223a2230326462356631642d386535632d346464612d383064342d303337363835343465616138222c22757365726e616d65223a223c544f444f3e222c2264617465223a22323032312d31322d32395430343a35393a34332e3037343831332b30303a3030222c226d73675f74797065223a22657865637574655f7265706c79222c2276657273696f6e223a22352e33227d01c07b226d73675f6964223a223238646635316334303933313433643339393131346664333439643530396634222c2273657373696f6e223a226231323139393364663235613432643839376135653163383362306337616665222c22757365726e616d65223a22757365726e616d65222c2264617465223a22313937302d30312d30315430303a30303a30302b30303a3030222c226d73675f74797065223a22657865637574655f72657175657374222c2276657273696f6e223a22352e32227d01027b7d00467b22737461747573223a226f6b222c22657865637574696f6e5f636f756e74223a322c227061796c6f6164223a5b5d2c22757365725f65787072657373696f6e73223a7b7d7d";
        let hex_data = hex::decode(data).unwrap();
        let mut bytes = BytesMut::from(hex_data.as_slice());
        let mut codec = ZmqCodec::new();
        codec.waiting_for = 1;
        codec.state = DecoderState::FrameHeader;

        let message = codec
            .decode(&mut bytes)
            .expect("decode success")
            .expect("single message");
        dbg!(&message);
        assert_eq!(bytes.len(), 0);
        match message {
            Message::Message(m) => {
                assert_eq!(6, m.into_vecdeque().len());
            }
            _ => panic!("wrong message type"),
        }
    }

    const OVERHEAD: usize = SocketOptions::FRAME_OVERHEAD;

    /// A codec past the greeting that holds every message to `limit`.
    fn limited_codec(limit: usize) -> ZmqCodec {
        let mut codec = ZmqCodec::new();
        codec.set_max_message_size(Some(limit));
        codec.waiting_for = 1;
        codec.state = DecoderState::FrameHeader;
        codec
    }

    /// One frame: its flags, its length as the frame announces it, and its body.
    fn put_frame(bytes: &mut BytesMut, command: bool, more: bool, body: &[u8]) {
        let long = body.len() > 255;
        let mut flags = 0;
        if more {
            flags |= 0b0000_0001;
        }
        if long {
            flags |= 0b0000_0010;
        }
        if command {
            flags |= 0b0000_0100;
        }
        bytes.put_u8(flags);
        if long {
            bytes.put_u64(body.len() as u64);
        } else {
            bytes.put_u8(body.len() as u8);
        }
        bytes.extend_from_slice(body);
    }

    /// The header of a long frame that announces `announced` bytes and sends none of them.
    fn long_header(command: bool, announced: u64) -> BytesMut {
        let mut bytes = BytesMut::with_capacity(9);
        bytes.put_u8(if command { 0b0000_0110 } else { 0b0000_0010 });
        bytes.put_u64(announced);
        bytes
    }

    fn message_frames(message: Message) -> Vec<Bytes> {
        match message {
            Message::Message(message) => message.into_vecdeque().into_iter().collect(),
            other => panic!("expected a message, decoded {:?}", other),
        }
    }

    #[test]
    fn a_long_frame_announcing_more_than_the_limit_fails_before_anything_is_reserved() {
        let mut codec = limited_codec(1024);
        let mut bytes = long_header(false, 1 << 40);
        let capacity = bytes.capacity();

        let error = codec
            .decode(&mut bytes)
            .expect_err("a frame of 1 TiB exceeds a limit of 1 KiB");

        match error {
            CodecError::MessageTooLarge { size, limit } => {
                assert_eq!(size, (1 << 40) + OVERHEAD as u64);
                assert_eq!(limit, 1024);
            }
            other => panic!("expected MessageTooLarge, got {:?}", other),
        }
        assert!(
            bytes.capacity() <= capacity,
            "nothing is reserved for a refused frame"
        );
    }

    #[test]
    fn the_largest_length_a_peer_can_announce_fails_without_overflow() {
        let mut codec = limited_codec(usize::MAX);
        let mut bytes = long_header(false, u64::MAX);

        let error = codec
            .decode(&mut bytes)
            .expect_err("no message holds u64::MAX bytes and a frame's handle");

        assert!(matches!(
            error,
            CodecError::MessageTooLarge {
                size: u64::MAX,
                limit: usize::MAX
            }
        ));
    }

    #[test]
    fn a_command_frame_above_the_limit_fails() {
        let mut codec = limited_codec(64);
        let mut bytes = long_header(true, 64);

        let error = codec
            .decode(&mut bytes)
            .expect_err("a command counts its handle too, so 64 bytes exceed a limit of 64");

        assert!(matches!(
            error,
            CodecError::MessageTooLarge { size, limit: 64 } if size == 64 + OVERHEAD as u64
        ));
    }

    #[test]
    fn a_message_exactly_at_the_limit_is_decoded() {
        let body = vec![7u8; 300];
        let mut codec = limited_codec(body.len() + OVERHEAD);
        let mut bytes = BytesMut::new();
        put_frame(&mut bytes, false, false, &body);

        let message = codec
            .decode(&mut bytes)
            .expect("a message at the limit is admitted")
            .expect("the whole message has arrived");

        assert_eq!(message_frames(message), vec![Bytes::from(body)]);
        assert!(bytes.is_empty());
    }

    #[test]
    fn a_multipart_message_counts_every_frame_against_the_limit() {
        let mut codec = limited_codec(100 + 2 * OVERHEAD);
        let mut bytes = BytesMut::new();
        put_frame(&mut bytes, false, true, &[1u8; 60]);
        put_frame(&mut bytes, false, false, &[2u8; 60]);

        let error = codec
            .decode(&mut bytes)
            .expect_err("two frames of 60 bytes exceed a limit of 100 bytes and two handles");

        assert!(matches!(
            error,
            CodecError::MessageTooLarge { size, .. } if size == 120 + 2 * OVERHEAD as u64
        ));
    }

    #[test]
    fn empty_frames_count_their_handles() {
        let frames = 10;
        let mut codec = limited_codec(frames * OVERHEAD);
        let mut bytes = BytesMut::new();
        for _ in 0..frames {
            put_frame(&mut bytes, false, true, &[]);
        }
        put_frame(&mut bytes, false, false, &[]);

        let error = codec
            .decode(&mut bytes)
            .expect_err("an eleventh empty frame exceeds the handles of ten");

        assert!(matches!(
            error,
            CodecError::MessageTooLarge { size, .. } if size == ((frames + 1) * OVERHEAD) as u64
        ));
    }

    #[test]
    fn each_message_starts_counting_again() {
        let mut codec = limited_codec(100 + 2 * OVERHEAD);
        let mut bytes = BytesMut::new();
        for _ in 0..3 {
            put_frame(&mut bytes, false, true, &[1u8; 50]);
            put_frame(&mut bytes, false, false, &[2u8; 50]);
        }

        for _ in 0..3 {
            let message = codec
                .decode(&mut bytes)
                .expect("each message fits the limit on its own")
                .expect("the whole message has arrived");
            assert_eq!(
                message_frames(message),
                vec![Bytes::from(vec![1u8; 50]), Bytes::from(vec![2u8; 50])]
            );
        }
        assert!(bytes.is_empty());
    }

    #[test]
    fn a_command_between_frames_leaves_the_message_count_alone() {
        let mut ready = BytesMut::new();
        ready.put_u8(5);
        ready.extend_from_slice(b"READY");
        let mut codec = limited_codec(100 + 2 * OVERHEAD);
        let mut bytes = BytesMut::new();
        put_frame(&mut bytes, false, true, &[1u8; 50]);
        put_frame(&mut bytes, true, false, &ready);
        put_frame(&mut bytes, false, false, &[2u8; 50]);

        let command = codec
            .decode(&mut bytes)
            .expect("the command fits the limit on its own")
            .expect("the command has arrived");
        assert!(matches!(command, Message::Command(_)));
        let message = codec
            .decode(&mut bytes)
            .expect("the message still fits the limit")
            .expect("the whole message has arrived");

        assert_eq!(
            message_frames(message),
            vec![Bytes::from(vec![1u8; 50]), Bytes::from(vec![2u8; 50])]
        );
    }

    /// Set in a child process that runs one test's body on a bounded stack.
    const BOUNDED_STACK_CHILD: &str = "ZEROMQ_BOUNDED_STACK_TEST_CHILD";

    /// The stack of a Tokio worker thread, where a socket decodes its peers' frames.
    const WORKER_STACK: usize = 2 * 1024 * 1024;

    /// Runs `body` on a thread with a worker's stack, in a child process running only the test at
    /// `test`, since a stack overflow aborts the process instead of failing the test.
    fn on_a_bounded_stack(test: &str, body: fn()) {
        if std::env::var_os(BOUNDED_STACK_CHILD).is_some() {
            std::thread::Builder::new()
                .stack_size(WORKER_STACK)
                .spawn(body)
                .expect("a thread with a worker's stack starts")
                .join()
                .expect("the body runs to its end on a worker's stack");
            eprintln!("bounded stack test completed");
            return;
        }
        let output = std::process::Command::new(std::env::current_exe().expect("the test binary"))
            .args(["--exact", test, "--nocapture"])
            .env(BOUNDED_STACK_CHILD, "1")
            .output()
            .expect("the test binary runs again as a child");
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            output.status.success(),
            "the decoder's process failed: {}\n{}",
            output.status,
            stderr
        );
        assert!(
            stderr.contains("bounded stack test completed"),
            "the child ran the test's body: {}",
            stderr
        );
    }

    #[test]
    fn thousands_of_empty_frames_decode_on_a_bounded_stack() {
        on_a_bounded_stack(
            "codec::zmq_codec::tests::thousands_of_empty_frames_decode_on_a_bounded_stack",
            || {
                let mut codec = ZmqCodec::new();
                codec.state = DecoderState::FrameHeader;
                codec.waiting_for = 1;
                let mut input = BytesMut::from([1, 0].repeat(7_000).as_slice());
                input.extend_from_slice(&[0, 0]);

                let frames = message_frames(
                    codec
                        .decode(&mut input)
                        .expect("decode success")
                        .expect("the whole message has arrived"),
                );

                assert_eq!(frames.len(), 7_001);
                assert!(frames.iter().all(Bytes::is_empty));
                assert!(input.is_empty());
            },
        );
    }

    #[test]
    fn a_burst_of_empty_frames_past_the_limit_fails_on_a_bounded_stack() {
        on_a_bounded_stack(
            "codec::zmq_codec::tests::a_burst_of_empty_frames_past_the_limit_fails_on_a_bounded_stack",
            || {
                let frames = 7_000;
                let mut codec = limited_codec(frames * OVERHEAD);
                let mut input = BytesMut::from([1, 0].repeat(2 * frames).as_slice());

                let error = codec
                    .decode(&mut input)
                    .expect_err("an empty frame past the handles of 7,000 exceeds the limit");

                assert!(matches!(
                    error,
                    CodecError::MessageTooLarge { size, .. }
                        if size == ((frames + 1) * OVERHEAD) as u64
                ));
            },
        );
    }

    #[test]
    fn a_fragmented_message_keeps_its_empty_frames_and_the_message_after_it() {
        let mut codec = ZmqCodec::new();
        codec.state = DecoderState::FrameHeader;
        codec.waiting_for = 1;
        let mut wire = [1, 0].repeat(7_000);
        wire.extend_from_slice(&[0, 1, b'x', 0, 1, b'y']);
        let mut input = BytesMut::new();
        let mut messages = Vec::new();

        // Odd chunks split frame headers as well as the boundary between the messages.
        for chunk in wire.chunks(127) {
            input.extend_from_slice(chunk);
            while let Some(message) = codec.decode(&mut input).expect("decode success") {
                messages.push(message_frames(message));
            }
        }

        assert_eq!(messages.len(), 2);
        assert_eq!(messages[0].len(), 7_001);
        assert!(messages[0].iter().take(7_000).all(Bytes::is_empty));
        assert_eq!(messages[0][7_000], Bytes::from_static(b"x"));
        assert_eq!(messages[1], vec![Bytes::from_static(b"y")]);
        assert!(input.is_empty());
    }

    #[test]
    fn without_a_limit_a_frame_reserves_what_it_announces() {
        let mut codec = ZmqCodec::new();
        codec.waiting_for = 1;
        codec.state = DecoderState::FrameHeader;
        let mut bytes = long_header(false, 1 << 20);

        assert!(codec
            .decode(&mut bytes)
            .expect("an unlimited codec admits any frame")
            .is_none());

        assert!(bytes.capacity() >= 1 << 20);
    }
}
