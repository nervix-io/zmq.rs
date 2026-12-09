use thiserror::Error;

/// Represents an error when encoding/decoding raw byte buffers and frames
#[non_exhaustive]
#[derive(Error, Debug)]
pub enum CodecError {
    #[error("{0}")]
    Command(&'static str),
    #[error("{0}")]
    Greeting(&'static str),
    #[error("{0}")]
    Mechanism(&'static str),
    #[error("{0}")]
    Decode(&'static str),
    /// A peer announced a frame that would take its message past the socket's maximum message
    /// size (`SocketOptions::max_message_size`), and nothing was reserved for the frame. `size` is
    /// what the message would count with the frame, or `u64::MAX` where that count exceeds it.
    #[error(
        "a message of at least {size} bytes exceeds the maximum message size of {limit} bytes"
    )]
    MessageTooLarge { size: u64, limit: usize },
    #[error("{0}")]
    Io(#[from] std::io::Error),
    #[error("{0}")]
    Other(&'static str),
}

pub(crate) type CodecResult<T> = Result<T, CodecError>;
