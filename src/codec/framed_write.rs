//! Writes messages to a connection as ZMTP 3.0 frames without copying their bodies: the writer
//! keeps each message's own bytes until the connection has taken them, encodes only the frame
//! headers, and hands a frame's header and body to the connection in one vectored write.

use super::error::CodecError;
use super::framed::FrameableWrite;
use super::Message;

use bytes::{Buf, Bytes, BytesMut};
use futures_io::AsyncWrite;
use futures_util::{ready, Sink};

use std::collections::VecDeque;
use std::io::{self, IoSlice};
use std::pin::Pin;
use std::task::{Context, Poll};

/// The longest frame header of ZMTP 3.0: a flags byte and an 8-byte length.
pub(super) const MAX_FRAME_HEADER: usize = 9;
/// The length of a ZMTP 3.0 frame header with a 1-byte length.
pub(super) const SHORT_FRAME_HEADER: usize = 2;
/// The longest body ZMTP 3.0 announces with a 1-byte length.
const MAX_SHORT_BODY: usize = u8::MAX as usize;
/// ZMTP 3.0's flag on every frame of a message but its last.
const MORE: u8 = 0b0000_0001;
/// ZMTP 3.0's flag on a frame whose length takes 8 bytes.
pub(super) const LONG: u8 = 0b0000_0010;

/// How many bytes of messages a connection holds, not yet written, before a send waits for
/// them, unless [`crate::SocketOptions::send_high_water_mark`] sets it: the default of
/// `asynchronous_codec::FramedWrite`, which this writer replaces.
pub(crate) const DEFAULT_SEND_HIGH_WATER_MARK: usize = 128 * 1024;

/// The most parts, frame headers and frame bodies, one vectored write passes: `IOV_MAX` on
/// Linux and macOS, the most one `writev` takes.
const MAX_WRITE_PARTS: usize = 1024;

/// The parts a write prepares on the stack, in two sizes so that a small multipart message, such
/// as a routing envelope, prepares little: up to 4 frames, then up to 32 frames. A write with
/// more parts prepares them on the heap.
const SMALL_STACK_WRITE_PARTS: usize = 8;
const LARGE_STACK_WRITE_PARTS: usize = 64;

/// A frame's header, and the part of it the connection has not taken yet.
#[derive(Clone, Copy)]
struct FrameHeader {
    bytes: [u8; MAX_FRAME_HEADER],
    start: usize,
    end: usize,
}

impl FrameHeader {
    fn new(body_len: usize, more: bool) -> Self {
        let mut bytes = [0u8; MAX_FRAME_HEADER];
        let flags = if more { MORE } else { 0 };
        let end = match u8::try_from(body_len) {
            Ok(short) => {
                bytes[0] = flags;
                bytes[1] = short;
                SHORT_FRAME_HEADER
            }
            Err(_) => {
                bytes[0] = flags | LONG;
                bytes[1..].copy_from_slice(&(body_len as u64).to_be_bytes());
                MAX_FRAME_HEADER
            }
        };
        Self {
            bytes,
            start: 0,
            end,
        }
    }

    fn len(body_len: usize) -> usize {
        if body_len > MAX_SHORT_BODY {
            MAX_FRAME_HEADER
        } else {
            SHORT_FRAME_HEADER
        }
    }

    fn unwritten(&self) -> &[u8] {
        &self.bytes[self.start..self.end]
    }
}

/// What the writer holds until the connection has taken it.
enum Queued {
    /// The frames of a message not yet fully written, front first, with the header of the front
    /// frame.
    Message {
        frames: VecDeque<Bytes>,
        front: FrameHeader,
    },
    /// A greeting or a command, which its own type encodes whole.
    Encoded(Bytes),
}

/// Whether the connection has taken all of something the writer holds.
enum Taken {
    All,
    Part,
}

impl Queued {
    /// Takes up to `written` bytes the connection accepted from the front of this item, and
    /// lowers `written` by what it took.
    fn take(&mut self, written: &mut usize) -> Taken {
        match self {
            Queued::Encoded(bytes) => {
                let taken = (*written).min(bytes.len());
                bytes.advance(taken);
                *written -= taken;
                if bytes.is_empty() {
                    Taken::All
                } else {
                    Taken::Part
                }
            }
            Queued::Message { frames, front } => loop {
                let from_header = (*written).min(front.end - front.start);
                front.start += from_header;
                *written -= from_header;
                if front.start < front.end {
                    return Taken::Part;
                }
                let body = match frames.front_mut() {
                    Some(body) => body,
                    None => return Taken::All,
                };
                let from_body = (*written).min(body.len());
                body.advance(from_body);
                *written -= from_body;
                if !body.is_empty() {
                    return Taken::Part;
                }
                frames.pop_front();
                match frames.front() {
                    Some(next) => *front = FrameHeader::new(next.len(), frames.len() > 1),
                    None => return Taken::All,
                }
            },
        }
    }
}

/// One part of a vectored write: bytes the writer holds, or the header of a frame that has not
/// started yet, which each write encodes anew.
enum Part<'a> {
    Held(&'a [u8]),
    Header { body_len: usize, more: bool },
}

/// Visits, in order, the parts of what `queue` holds, until `visit` returns `false`.
fn visit_parts<'a>(queue: &'a VecDeque<Queued>, mut visit: impl FnMut(Part<'a>) -> bool) {
    for queued in queue {
        match queued {
            Queued::Encoded(bytes) => {
                if !visit(Part::Held(bytes)) {
                    return;
                }
            }
            Queued::Message { frames, front } => {
                for (index, body) in frames.iter().enumerate() {
                    let header = if index == 0 {
                        Part::Held(front.unwritten())
                    } else {
                        Part::Header {
                            body_len: body.len(),
                            more: index + 1 < frames.len(),
                        }
                    };
                    let header_is_written = matches!(header, Part::Held(held) if held.is_empty());
                    if !header_is_written && !visit(header) {
                        return;
                    }
                    if !body.is_empty() && !visit(Part::Held(body)) {
                        return;
                    }
                }
            }
        }
    }
}

/// How many parts the next write passes: what `queue` holds, up to `MAX_WRITE_PARTS`.
fn parts_to_write(queue: &VecDeque<Queued>) -> usize {
    let mut count = 0;
    visit_parts(queue, |_| {
        count += 1;
        count < MAX_WRITE_PARTS
    });
    count
}

/// Fills `parts` from the front of `queue`, encoding the headers of frames that have not started
/// into `headers`, which has room for as many headers as `parts` has parts. Returns how many
/// parts it filled, and whether `queue` holds more parts than `parts` has room for.
fn fill_parts<'a>(
    queue: &'a VecDeque<Queued>,
    headers: &'a mut [[u8; MAX_FRAME_HEADER]],
    parts: &mut [IoSlice<'a>],
) -> (usize, bool) {
    let mut free_headers = headers.iter_mut();
    let mut filled = 0;
    let mut more = false;
    visit_parts(queue, |part| {
        if filled == parts.len() {
            more = true;
            return false;
        }
        let bytes: &'a [u8] = match part {
            Part::Held(held) => held,
            Part::Header { body_len, more } => {
                let header = FrameHeader::new(body_len, more);
                let slot = match free_headers.next() {
                    Some(slot) => slot,
                    None => {
                        unreachable!("`headers` has room for as many headers as there are parts")
                    }
                };
                *slot = header.bytes;
                let slot: &'a [u8; MAX_FRAME_HEADER] = slot;
                &slot[..header.end]
            }
        };
        parts[filled] = IoSlice::new(bytes);
        filled += 1;
        true
    });
    (filled, more)
}

/// The writing half of a framed connection.
pub struct ZmqFramedWrite {
    inner: Box<dyn FrameableWrite>,
    queue: VecDeque<Queued>,
    /// How many bytes on the wire `queue` holds that the connection has not taken: frame headers
    /// and bodies.
    queued_bytes: usize,
    send_high_water_mark: usize,
}

impl ZmqFramedWrite {
    pub(crate) fn new(inner: Box<dyn FrameableWrite>) -> Self {
        Self {
            inner,
            queue: VecDeque::new(),
            queued_bytes: 0,
            send_high_water_mark: DEFAULT_SEND_HIGH_WATER_MARK,
        }
    }

    /// Makes a send wait while the writer holds at least `mark` bytes on the wire that the
    /// connection has not taken.
    pub(crate) fn set_send_high_water_mark(&mut self, mark: usize) {
        self.send_high_water_mark = mark;
    }

    fn queue_message(&mut self, frames: VecDeque<Bytes>) {
        let first_len = match frames.front() {
            Some(first) => first.len(),
            None => return,
        };
        for body in &frames {
            self.queued_bytes += FrameHeader::len(body.len()) + body.len();
        }
        let front = FrameHeader::new(first_len, frames.len() > 1);
        self.queue.push_back(Queued::Message { frames, front });
    }

    fn queue_encoded(&mut self, bytes: BytesMut) {
        if bytes.is_empty() {
            return;
        }
        self.queued_bytes += bytes.len();
        self.queue.push_back(Queued::Encoded(bytes.freeze()));
    }

    /// Writes from the front of the queue as much as the connection takes in one vectored
    /// write.
    fn poll_write_queued(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let written = match (self.queue.len(), self.queue.front()) {
            // The common send: one frame alone in the queue, written as its header and its body.
            (1, Some(Queued::Message { frames, front })) if frames.len() == 1 => {
                let parts = [IoSlice::new(front.unwritten()), IoSlice::new(&frames[0])];
                ready!(Pin::new(&mut self.inner).poll_write_vectored(cx, &parts))?
            }
            (1, Some(Queued::Encoded(bytes))) => {
                ready!(Pin::new(&mut self.inner).poll_write(cx, bytes))?
            }
            _ => ready!(self.poll_write_parts(cx))?,
        };
        if written == 0 {
            return Poll::Ready(Err(io::ErrorKind::WriteZero.into()));
        }
        self.advance(written);
        Poll::Ready(Ok(()))
    }

    /// Writes the parts of everything the queue holds, up to `MAX_WRITE_PARTS`, in one vectored
    /// write, and returns how many bytes the connection took.
    fn poll_write_parts(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<usize>> {
        if let Some(written) = self.poll_write_from_stack::<SMALL_STACK_WRITE_PARTS>(cx) {
            return written;
        }
        if let Some(written) = self.poll_write_from_stack::<LARGE_STACK_WRITE_PARTS>(cx) {
            return written;
        }
        let needed = parts_to_write(&self.queue);
        let mut headers = vec![[0u8; MAX_FRAME_HEADER]; needed];
        let mut parts = vec![IoSlice::new(&[]); needed];
        let (filled, _) = fill_parts(&self.queue, &mut headers, &mut parts);
        Pin::new(&mut self.inner).poll_write_vectored(cx, &parts[..filled])
    }

    /// Writes the parts of everything the queue holds in one vectored write prepared on the
    /// stack, or returns `None` when the queue holds more than `PARTS` parts.
    fn poll_write_from_stack<const PARTS: usize>(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Option<Poll<io::Result<usize>>> {
        let mut headers = [[0u8; MAX_FRAME_HEADER]; PARTS];
        let mut parts = [IoSlice::new(&[]); PARTS];
        let (filled, more) = fill_parts(&self.queue, &mut headers, &mut parts);
        if more {
            return None;
        }
        Some(Pin::new(&mut self.inner).poll_write_vectored(cx, &parts[..filled]))
    }

    fn advance(&mut self, mut written: usize) {
        if written == self.queued_bytes {
            // The connection took everything, as it usually does.
            self.queue.clear();
            self.queued_bytes = 0;
            return;
        }
        self.queued_bytes -= written;
        while let Some(front) = self.queue.front_mut() {
            match front.take(&mut written) {
                Taken::All => {
                    self.queue.pop_front();
                }
                Taken::Part => break,
            }
        }
    }
}

impl Sink<Message> for ZmqFramedWrite {
    type Error = CodecError;

    fn poll_ready(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        let this = self.get_mut();
        while !this.queue.is_empty() && this.queued_bytes >= this.send_high_water_mark {
            ready!(this.poll_write_queued(cx))?;
        }
        Poll::Ready(Ok(()))
    }

    fn start_send(self: Pin<&mut Self>, item: Message) -> Result<(), Self::Error> {
        let this = self.get_mut();
        match item {
            Message::Greeting(greeting) => this.queue_encoded(greeting.into()),
            Message::Command(command) => this.queue_encoded(command.into()),
            Message::Message(message) => this.queue_message(message.into_vecdeque()),
        }
        Ok(())
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        let this = self.get_mut();
        while !this.queue.is_empty() {
            ready!(this.poll_write_queued(cx))?;
        }
        ready!(Pin::new(&mut this.inner).poll_flush(cx))?;
        Poll::Ready(Ok(()))
    }

    fn poll_close(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        ready!(self.as_mut().poll_flush(cx))?;
        ready!(Pin::new(&mut self.get_mut().inner).poll_close(cx))?;
        Poll::Ready(Ok(()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::async_rt;
    use crate::codec::{ZmqCommand, ZmqGreeting};
    use crate::{SocketType, ZmqMessage};

    use futures_util::SinkExt;
    use parking_lot::Mutex;
    use std::sync::Arc;

    /// What a connection was asked to write: every vectored write as the parts it was given, and
    /// the bytes it took.
    #[derive(Default)]
    struct Recorded {
        writes: Vec<Vec<(usize, Vec<u8>)>>,
        taken: Vec<u8>,
    }

    /// A connection that takes at most `accept` bytes per write, and none at all, keeping the
    /// writer waiting, when `accept` is 0.
    struct RecordingConnection {
        recorded: Arc<Mutex<Recorded>>,
        accept: usize,
    }

    impl AsyncWrite for RecordingConnection {
        fn poll_write(
            self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            buf: &[u8],
        ) -> Poll<io::Result<usize>> {
            self.poll_write_vectored(cx, &[IoSlice::new(buf)])
        }

        fn poll_write_vectored(
            self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
            bufs: &[IoSlice<'_>],
        ) -> Poll<io::Result<usize>> {
            if self.accept == 0 {
                return Poll::Pending;
            }
            let mut recorded = self.recorded.lock();
            recorded.writes.push(
                bufs.iter()
                    .map(|part| (part.as_ptr() as usize, part.to_vec()))
                    .collect(),
            );
            let mut taken = 0;
            for part in bufs {
                let take = part.len().min(self.accept - taken);
                recorded.taken.extend_from_slice(&part[..take]);
                taken += take;
                if taken == self.accept {
                    break;
                }
            }
            Poll::Ready(Ok(taken))
        }

        fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }

        fn poll_close(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }
    }

    fn writer(accept: usize) -> (ZmqFramedWrite, Arc<Mutex<Recorded>>) {
        let recorded = Arc::new(Mutex::new(Recorded::default()));
        let connection = RecordingConnection {
            recorded: recorded.clone(),
            accept,
        };
        (ZmqFramedWrite::new(Box::new(connection)), recorded)
    }

    fn message(frames: &[&[u8]]) -> ZmqMessage {
        let frames: Vec<Bytes> = frames.iter().map(|f| Bytes::copy_from_slice(f)).collect();
        ZmqMessage::try_from(frames).expect("a message has a frame")
    }

    /// The bytes ZMTP 3.0 puts on the wire for `frames`, written out from the specification.
    fn on_the_wire(frames: &[&[u8]]) -> Vec<u8> {
        let mut wire = Vec::new();
        for (index, frame) in frames.iter().enumerate() {
            let more = if index + 1 < frames.len() { 1 } else { 0 };
            if frame.len() > 255 {
                wire.push(more | 2);
                wire.extend_from_slice(&(frame.len() as u64).to_be_bytes());
            } else {
                wire.push(more);
                wire.push(frame.len() as u8);
            }
            wire.extend_from_slice(frame);
        }
        wire
    }

    #[async_rt::test]
    async fn a_message_leaves_as_its_zmtp_frames() {
        let long = vec![7u8; 300];
        let boundary = vec![8u8; 255];
        let frames: [&[u8]; 5] = [b"", b"short", &boundary, &long, b"last"];
        let (mut writer, recorded) = writer(usize::MAX);

        writer
            .send(Message::Message(message(&frames)))
            .await
            .expect("the connection takes the message");

        assert_eq!(recorded.lock().taken, on_the_wire(&frames));
    }

    #[async_rt::test]
    async fn a_greeting_and_a_command_leave_as_their_types_encode_them() {
        let (mut writer, recorded) = writer(usize::MAX);
        let greeting = ZmqGreeting::default();
        let command = ZmqCommand::ready(SocketType::PUSH);
        let mut expected = BytesMut::from(greeting);
        expected.extend_from_slice(&BytesMut::from(command.clone()));

        writer
            .send(Message::Greeting(greeting))
            .await
            .expect("the connection takes the greeting");
        writer
            .send(Message::Command(command))
            .await
            .expect("the connection takes the command");

        assert_eq!(recorded.lock().taken, expected.to_vec());
    }

    #[async_rt::test]
    async fn a_frame_body_leaves_from_the_message_s_own_bytes_with_its_header_in_one_write() {
        let body = Bytes::from(vec![5u8; 4096]);
        let body_address = body.as_ptr() as usize;
        let (mut writer, recorded) = writer(usize::MAX);

        writer
            .send(Message::Message(ZmqMessage::from(body)))
            .await
            .expect("the connection takes the message");

        let recorded = recorded.lock();
        assert_eq!(recorded.writes.len(), 1, "one write per message");
        let parts = &recorded.writes[0];
        assert_eq!(parts.len(), 2, "the header and the body");
        assert_eq!(parts[0].1, on_the_wire(&[&[5u8; 4096]])[..9].to_vec());
        assert_eq!(parts[1].0, body_address, "the body was copied");
    }

    #[async_rt::test]
    async fn a_connection_that_takes_a_few_bytes_at_a_time_gets_every_byte_once() {
        let long = vec![3u8; 1000];
        let frames: [&[u8]; 4] = [b"a", b"", &long, b"end"];
        let (mut writer, recorded) = writer(7);

        writer
            .send(Message::Message(message(&frames)))
            .await
            .expect("the connection takes the message");
        writer
            .send(Message::Message(message(&frames)))
            .await
            .expect("the connection takes the second message");

        let mut expected = on_the_wire(&frames);
        expected.extend(on_the_wire(&frames));
        assert_eq!(recorded.lock().taken, expected);
        assert_eq!(writer.queued_bytes, 0);
        assert!(writer.queue.is_empty());
    }

    #[async_rt::test]
    async fn a_message_of_more_frames_than_one_write_passes_leaves_whole() {
        let frames: Vec<Vec<u8>> = (0..1500u32).map(|i| i.to_be_bytes().to_vec()).collect();
        let frame_refs: Vec<&[u8]> = frames.iter().map(Vec::as_slice).collect();
        let (mut writer, recorded) = writer(usize::MAX);

        writer
            .send(Message::Message(message(&frame_refs)))
            .await
            .expect("the connection takes the message");

        let recorded = recorded.lock();
        assert_eq!(recorded.taken, on_the_wire(&frame_refs));
        assert!(recorded
            .writes
            .iter()
            .all(|parts| parts.len() <= MAX_WRITE_PARTS));
        assert_eq!(recorded.writes.len(), 3, "1500 frames are 3000 parts");
    }

    #[test]
    fn a_send_waits_only_while_the_writer_holds_its_mark() {
        let (mut writer, _recorded) = writer(0);
        writer.set_send_high_water_mark(1);
        let waker = futures_task::noop_waker();
        let mut cx = Context::from_waker(&waker);

        assert!(matches!(
            Pin::new(&mut writer).poll_ready(&mut cx),
            Poll::Ready(Ok(()))
        ));
        Pin::new(&mut writer)
            .start_send(Message::Message(ZmqMessage::from("held")))
            .expect("an empty writer takes a message");
        assert_eq!(writer.queued_bytes, 6);
        // The connection takes nothing, so the held message keeps the next send waiting.
        assert!(Pin::new(&mut writer).poll_ready(&mut cx).is_pending());
    }
}
