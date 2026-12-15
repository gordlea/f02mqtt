//! Framing for the Flipper RPC session: every message is a protobuf `PB.Main` preceded by its
//! length as a varint (protobuf's "length delimited" encoding).

use anyhow::{Result, bail};
use bytes::{Buf, BytesMut};
use flipper_rpc::proto::Main;
use prost::Message;

/// The largest frame we accept. Storage reads come in 512 byte chunks, so anything near this is
/// a desynchronised stream rather than a real message.
const MAX_FRAME_LEN: usize = 64 * 1024;

/// Encodes a message with its varint length prefix.
pub fn encode(msg: &Main) -> Vec<u8> {
    msg.encode_length_delimited_to_vec()
}

/// Reads a varint length prefix from the start of `buf`.
/// Returns `Ok(None)` when more bytes are needed, otherwise the value and the prefix length.
fn read_len_prefix(buf: &[u8]) -> Result<Option<(usize, usize)>> {
    let mut value: u64 = 0;
    for (i, byte) in buf.iter().enumerate() {
        if i >= 10 {
            bail!("frame length prefix is longer than 10 bytes");
        }
        value |= u64::from(byte & 0x7f) << (7 * i);
        if byte & 0x80 == 0 {
            return Ok(Some((value as usize, i + 1)));
        }
    }
    Ok(None)
}

/// Takes one complete message off the front of `buf`, if one is there.
/// Returns `Ok(None)` and leaves `buf` untouched when the frame is still incomplete.
pub fn decode(buf: &mut BytesMut) -> Result<Option<Main>> {
    let Some((len, prefix)) = read_len_prefix(buf)? else {
        return Ok(None);
    };
    if len > MAX_FRAME_LEN {
        bail!("frame of {len} bytes is larger than the {MAX_FRAME_LEN} byte limit");
    }
    if buf.len() < prefix + len {
        return Ok(None);
    }
    buf.advance(prefix);
    let frame = buf.split_to(len);
    Ok(Some(Main::decode(frame.freeze())?))
}

#[cfg(test)]
mod tests {
    use super::*;
    use flipper_rpc::proto::{main::Content, system::PingRequest};

    fn ping(id: u32, data: Vec<u8>) -> Main {
        Main {
            command_id: id,
            command_status: 0,
            has_next: false,
            content: Some(Content::SystemPingRequest(PingRequest { data })),
        }
    }

    #[test]
    fn round_trip() {
        let msg = ping(7, vec![1, 2, 3]);
        let mut buf = BytesMut::from(&encode(&msg)[..]);
        assert_eq!(decode(&mut buf).unwrap(), Some(msg));
        assert!(buf.is_empty());
    }

    #[test]
    fn partial_frames_wait_for_more_bytes() {
        let a = ping(1, vec![9; 300]); // long enough for a two byte length prefix
        let b = ping(2, vec![]);
        let mut wire = encode(&a);
        wire.extend(encode(&b));

        let mut buf = BytesMut::new();
        let mut out = vec![];
        // feed one byte at a time, the worst case of a serial read
        for byte in wire {
            buf.extend_from_slice(&[byte]);
            while let Some(msg) = decode(&mut buf).unwrap() {
                out.push(msg);
            }
        }
        assert_eq!(out, vec![a, b]);
        assert!(buf.is_empty());
    }

    #[test]
    fn empty_buffer_needs_more() {
        assert_eq!(decode(&mut BytesMut::new()).unwrap(), None);
    }

    #[test]
    fn oversized_frame_is_an_error() {
        // varint for 1 MiB
        let mut buf = BytesMut::from(&[0x80, 0x80, 0x40][..]);
        assert!(decode(&mut buf).is_err());
    }

    #[test]
    fn runaway_varint_is_an_error() {
        let mut buf = BytesMut::from(&[0xff; 11][..]);
        assert!(decode(&mut buf).is_err());
    }
}
