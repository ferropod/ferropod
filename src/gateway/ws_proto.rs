use axum::{
    body::Body,
    http::{header, HeaderMap, HeaderValue, Method, StatusCode},
    response::Response,
};
use base64::Engine as _;
use bytes::BytesMut;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

const WS_GUID: &[u8] = b"258EAFA5-E914-47DA-95CA-C5AB0DC85B11";
pub const DEFAULT_MAX_WS_PAYLOAD_BYTES: usize = 1024 * 1024;
const MAX_CONTROL_PAYLOAD_BYTES: usize = 125;

/// Pure-Rust RFC 3174 SHA-1 digest used for RFC 6455 `Sec-WebSocket-Accept`.
pub fn sha1_digest(input: &[u8]) -> [u8; 20] {
    let mut h: [u32; 5] = [
        0x6745_2301,
        0xEFCD_AB89,
        0x98BA_DCFE,
        0x1032_5476,
        0xC3D2_E1F0,
    ];

    let bit_len = (input.len() as u64).wrapping_mul(8);
    let mut msg = Vec::with_capacity(input.len() + 72);
    msg.extend_from_slice(input);
    msg.push(0x80);
    while (msg.len() % 64) != 56 {
        msg.push(0x00);
    }
    msg.extend_from_slice(&bit_len.to_be_bytes());

    let (chunks, _) = msg.as_chunks::<64>();
    for chunk in chunks {
        let mut w = [0u32; 80];
        let (words, _) = chunk.as_chunks::<4>();
        for (i, word) in words.iter().enumerate() {
            w[i] = u32::from_be_bytes(*word);
        }
        for i in 16..80 {
            w[i] = (w[i - 3] ^ w[i - 8] ^ w[i - 14] ^ w[i - 16]).rotate_left(1);
        }

        let [mut a, mut b, mut c, mut d, mut e] = h;
        for (i, &wi) in w.iter().enumerate() {
            let (f, k) = match i {
                0..=19 => ((b & c) | ((!b) & d), 0x5A82_7999u32),
                20..=39 => (b ^ c ^ d, 0x6ED9_EBA1u32),
                40..=59 => ((b & c) | (b & d) | (c & d), 0x8F1B_BCDC),
                _ => (b ^ c ^ d, 0xCA62_C1D6),
            };
            let temp = a
                .rotate_left(5)
                .wrapping_add(f)
                .wrapping_add(e)
                .wrapping_add(k)
                .wrapping_add(wi);
            e = d;
            d = c;
            c = b.rotate_left(30);
            b = a;
            a = temp;
        }

        h[0] = h[0].wrapping_add(a);
        h[1] = h[1].wrapping_add(b);
        h[2] = h[2].wrapping_add(c);
        h[3] = h[3].wrapping_add(d);
        h[4] = h[4].wrapping_add(e);
    }

    let mut out = [0u8; 20];
    for (i, word) in h.iter().enumerate() {
        out[i * 4..i * 4 + 4].copy_from_slice(&word.to_be_bytes());
    }
    out
}

/// Compute `Sec-WebSocket-Accept` from `Sec-WebSocket-Key` per RFC 6455 Section 1.3.
pub fn compute_accept_key(sec_websocket_key: &str) -> String {
    let trimmed = sec_websocket_key.trim();
    let mut buf = Vec::with_capacity(trimmed.len() + WS_GUID.len());
    buf.extend_from_slice(trimmed.as_bytes());
    buf.extend_from_slice(WS_GUID);
    let digest = sha1_digest(&buf);
    base64::engine::general_purpose::STANDARD.encode(digest)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WsHandshakeAccept {
    pub accept_key: String,
    pub protocol: Option<String>,
}

#[derive(Debug)]
pub enum WsProtoError {
    HandshakeError(StatusCode, &'static str),
    ProtocolError(&'static str),
    PayloadTooLarge,
    InvalidUtf8,
    Io(std::io::Error),
}

impl WsProtoError {
    pub fn close_code(&self) -> u16 {
        match self {
            Self::PayloadTooLarge => 1009,
            Self::InvalidUtf8 => 1007,
            Self::ProtocolError(_) => 1002,
            Self::HandshakeError(_, _) | Self::Io(_) => 1006,
        }
    }
}

impl std::fmt::Display for WsProtoError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::HandshakeError(code, msg) => {
                write!(f, "websocket handshake error ({code}): {msg}")
            }
            Self::ProtocolError(msg) => write!(f, "websocket protocol error: {msg}"),
            Self::PayloadTooLarge => write!(f, "websocket payload exceeds maximum allowed size"),
            Self::InvalidUtf8 => write!(f, "invalid UTF-8 in websocket text/close frame"),
            Self::Io(e) => write!(f, "websocket io error: {e}"),
        }
    }
}

impl std::error::Error for WsProtoError {}

impl From<std::io::Error> for WsProtoError {
    fn from(value: std::io::Error) -> Self {
        Self::Io(value)
    }
}

fn header_contains_token(headers: &HeaderMap, name: header::HeaderName, token: &str) -> bool {
    headers.get_all(name).iter().any(|val| {
        val.to_str().is_ok_and(|s| {
            s.split(',')
                .any(|part| part.trim().eq_ignore_ascii_case(token))
        })
    })
}

/// Returns `true` when the HTTP request headers advertise a WebSocket upgrade.
pub fn is_websocket_upgrade(headers: &HeaderMap) -> bool {
    header_contains_token(headers, header::UPGRADE, "websocket")
        && header_contains_token(headers, header::CONNECTION, "upgrade")
}

/// Validate an incoming RFC 6455 HTTP/1.1 WebSocket upgrade handshake.
pub fn validate_handshake(
    method: &Method,
    headers: &HeaderMap,
) -> std::result::Result<WsHandshakeAccept, WsProtoError> {
    if *method != Method::GET {
        return Err(WsProtoError::HandshakeError(
            StatusCode::METHOD_NOT_ALLOWED,
            "websocket upgrade requires GET",
        ));
    }
    if !header_contains_token(headers, header::CONNECTION, "upgrade") {
        return Err(WsProtoError::HandshakeError(
            StatusCode::UPGRADE_REQUIRED,
            "missing Connection: Upgrade header",
        ));
    }
    if !header_contains_token(headers, header::UPGRADE, "websocket") {
        return Err(WsProtoError::HandshakeError(
            StatusCode::UPGRADE_REQUIRED,
            "missing Upgrade: websocket header",
        ));
    }
    let version = headers
        .get("sec-websocket-version")
        .and_then(|v| v.to_str().ok())
        .map(str::trim);
    if version != Some("13") {
        return Err(WsProtoError::HandshakeError(
            StatusCode::BAD_REQUEST,
            "Sec-WebSocket-Version must be 13",
        ));
    }
    let key = headers
        .get("sec-websocket-key")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .ok_or(WsProtoError::HandshakeError(
            StatusCode::BAD_REQUEST,
            "missing Sec-WebSocket-Key header",
        ))?;
    let decoded_key = base64::engine::general_purpose::STANDARD
        .decode(key)
        .map_err(|_| {
            WsProtoError::HandshakeError(StatusCode::BAD_REQUEST, "invalid Sec-WebSocket-Key")
        })?;
    if decoded_key.len() != 16 {
        return Err(WsProtoError::HandshakeError(
            StatusCode::BAD_REQUEST,
            "Sec-WebSocket-Key must decode to 16 bytes",
        ));
    }

    Ok(WsHandshakeAccept {
        accept_key: compute_accept_key(key),
        protocol: None,
    })
}

/// Build the `101 Switching Protocols` HTTP response for an accepted WebSocket upgrade.
pub fn handshake_response(accept: &WsHandshakeAccept) -> Response {
    let mut builder = Response::builder()
        .status(StatusCode::SWITCHING_PROTOCOLS)
        .header(header::UPGRADE, HeaderValue::from_static("websocket"))
        .header(header::CONNECTION, HeaderValue::from_static("Upgrade"));
    if let Ok(hv) = HeaderValue::from_str(&accept.accept_key) {
        builder = builder.header("sec-websocket-accept", hv);
    }
    if let Some(proto) = accept.protocol.as_deref() {
        if let Ok(hv) = HeaderValue::from_str(proto) {
            builder = builder.header("sec-websocket-protocol", hv);
        }
    }
    builder
        .body(Body::empty())
        .unwrap_or_else(|_| Response::new(Body::empty()))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum OpCode {
    Continuation = 0x0,
    Text = 0x1,
    Binary = 0x2,
    Close = 0x8,
    Ping = 0x9,
    Pong = 0xA,
}

impl OpCode {
    fn from_u8(raw: u8) -> std::result::Result<Self, WsProtoError> {
        match raw {
            0x0 => Ok(Self::Continuation),
            0x1 => Ok(Self::Text),
            0x2 => Ok(Self::Binary),
            0x8 => Ok(Self::Close),
            0x9 => Ok(Self::Ping),
            0xA => Ok(Self::Pong),
            _ => Err(WsProtoError::ProtocolError("unsupported opcode")),
        }
    }

    fn is_control(self) -> bool {
        matches!(self, Self::Close | Self::Ping | Self::Pong)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WsMessage {
    Text(String),
    Binary(Vec<u8>),
    Ping(Vec<u8>),
    Pong(Vec<u8>),
    Close(Option<(u16, String)>),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FragmentKind {
    Text,
    Binary,
}

#[derive(Debug, Clone)]
struct RawFrame {
    fin: bool,
    opcode: OpCode,
    payload: Vec<u8>,
}

fn is_valid_wire_close_code(code: u16) -> bool {
    matches!(code, 1000..=1003 | 1007..=1011 | 3000..=4999)
}

fn parse_close_payload(payload: &[u8]) -> std::result::Result<Option<(u16, String)>, WsProtoError> {
    if payload.is_empty() {
        return Ok(None);
    }
    if payload.len() == 1 {
        return Err(WsProtoError::ProtocolError(
            "close frame cannot have 1-byte payload",
        ));
    }
    let code = u16::from_be_bytes([payload[0], payload[1]]);
    if !is_valid_wire_close_code(code) {
        return Err(WsProtoError::ProtocolError("invalid close status code"));
    }
    let reason = std::str::from_utf8(&payload[2..])
        .map_err(|_| WsProtoError::InvalidUtf8)?
        .to_string();
    Ok(Some((code, reason)))
}

/// Cancellation-safe RFC 6455 frame reader with continuation reassembly and payload size enforcement.
pub struct WsFrameReader<R> {
    reader: R,
    buf: BytesMut,
    max_payload_size: usize,
    expect_masked: bool,
    fragmented: Option<(FragmentKind, Vec<u8>)>,
}

impl<R: AsyncRead + Unpin> WsFrameReader<R> {
    pub fn new(reader: R, max_payload_size: usize, expect_masked: bool) -> Self {
        Self {
            reader,
            buf: BytesMut::with_capacity(4096),
            max_payload_size: max_payload_size.max(125),
            expect_masked,
            fragmented: None,
        }
    }

    pub fn with_initial_bytes(
        reader: R,
        max_payload_size: usize,
        expect_masked: bool,
        initial: &[u8],
    ) -> Self {
        let mut buf = BytesMut::with_capacity(4096.max(initial.len()));
        buf.extend_from_slice(initial);
        Self {
            reader,
            buf,
            max_payload_size: max_payload_size.max(125),
            expect_masked,
            fragmented: None,
        }
    }

    pub fn into_inner(self) -> R {
        self.reader
    }

    fn try_decode_frame(&mut self) -> std::result::Result<Option<RawFrame>, WsProtoError> {
        if self.buf.len() < 2 {
            return Ok(None);
        }
        let b0 = self.buf[0];
        let b1 = self.buf[1];

        let fin = (b0 & 0x80) != 0;
        let rsv = b0 & 0x70;
        if rsv != 0 {
            return Err(WsProtoError::ProtocolError("non-zero RSV bits"));
        }
        let opcode = OpCode::from_u8(b0 & 0x0F)?;
        let masked = (b1 & 0x80) != 0;
        if masked != self.expect_masked {
            return Err(WsProtoError::ProtocolError(if self.expect_masked {
                "client frame must be masked"
            } else {
                "server frame must not be masked"
            }));
        }

        let len_code = b1 & 0x7F;
        if opcode.is_control() {
            if !fin {
                return Err(WsProtoError::ProtocolError("control frame fragmented"));
            }
            if len_code > MAX_CONTROL_PAYLOAD_BYTES as u8 {
                return Err(WsProtoError::ProtocolError(
                    "control frame payload exceeds 125 bytes",
                ));
            }
        }

        let (payload_len, header_len): (u64, usize) = match len_code {
            0..=125 => (u64::from(len_code), 2),
            126 => {
                if self.buf.len() < 4 {
                    return Ok(None);
                }
                let ext = u16::from_be_bytes([self.buf[2], self.buf[3]]);
                if ext < 126 {
                    return Err(WsProtoError::ProtocolError(
                        "non-canonical 16-bit payload length",
                    ));
                }
                (u64::from(ext), 4)
            }
            127 => {
                if self.buf.len() < 10 {
                    return Ok(None);
                }
                let ext = u64::from_be_bytes([
                    self.buf[2],
                    self.buf[3],
                    self.buf[4],
                    self.buf[5],
                    self.buf[6],
                    self.buf[7],
                    self.buf[8],
                    self.buf[9],
                ]);
                if (ext & (1u64 << 63)) != 0 || ext < 65_536 {
                    return Err(WsProtoError::ProtocolError("invalid 64-bit payload length"));
                }
                (ext, 10)
            }
            _ => unreachable!(),
        };

        if payload_len > self.max_payload_size as u64 {
            return Err(WsProtoError::PayloadTooLarge);
        }
        let payload_len_usize = payload_len as usize;
        let mask_len = if masked { 4 } else { 0 };
        let total_frame_len = header_len + mask_len + payload_len_usize;
        if self.buf.len() < total_frame_len {
            return Ok(None);
        }

        let mask_key = if masked {
            Some([
                self.buf[header_len],
                self.buf[header_len + 1],
                self.buf[header_len + 2],
                self.buf[header_len + 3],
            ])
        } else {
            None
        };
        let payload_start = header_len + mask_len;
        let mut payload = self.buf[payload_start..total_frame_len].to_vec();
        if let Some(mask) = mask_key {
            for (i, byte) in payload.iter_mut().enumerate() {
                *byte ^= mask[i & 3];
            }
        }
        let _ = self.buf.split_to(total_frame_len);

        Ok(Some(RawFrame {
            fin,
            opcode,
            payload,
        }))
    }

    /// Read the next complete WebSocket message (reassembling fragmented data frames and
    /// allowing interleaved control frames). Returns `Ok(None)` on clean EOF.
    pub async fn next_message(&mut self) -> std::result::Result<Option<WsMessage>, WsProtoError> {
        loop {
            if let Some(frame) = self.try_decode_frame()? {
                match frame.opcode {
                    OpCode::Ping => return Ok(Some(WsMessage::Ping(frame.payload))),
                    OpCode::Pong => return Ok(Some(WsMessage::Pong(frame.payload))),
                    OpCode::Close => {
                        let parsed = parse_close_payload(&frame.payload)?;
                        return Ok(Some(WsMessage::Close(parsed)));
                    }
                    OpCode::Text | OpCode::Binary => {
                        if self.fragmented.is_some() {
                            return Err(WsProtoError::ProtocolError(
                                "new data frame started before fragmented message finished",
                            ));
                        }
                        let kind = if frame.opcode == OpCode::Text {
                            FragmentKind::Text
                        } else {
                            FragmentKind::Binary
                        };
                        if frame.fin {
                            return match kind {
                                FragmentKind::Text => {
                                    let text = String::from_utf8(frame.payload)
                                        .map_err(|_| WsProtoError::InvalidUtf8)?;
                                    Ok(Some(WsMessage::Text(text)))
                                }
                                FragmentKind::Binary => Ok(Some(WsMessage::Binary(frame.payload))),
                            };
                        }
                        self.fragmented = Some((kind, frame.payload));
                    }
                    OpCode::Continuation => {
                        let Some((kind, mut acc)) = self.fragmented.take() else {
                            return Err(WsProtoError::ProtocolError(
                                "unexpected continuation frame",
                            ));
                        };
                        if acc.len().saturating_add(frame.payload.len()) > self.max_payload_size {
                            return Err(WsProtoError::PayloadTooLarge);
                        }
                        acc.extend_from_slice(&frame.payload);
                        if frame.fin {
                            return match kind {
                                FragmentKind::Text => {
                                    let text = String::from_utf8(acc)
                                        .map_err(|_| WsProtoError::InvalidUtf8)?;
                                    Ok(Some(WsMessage::Text(text)))
                                }
                                FragmentKind::Binary => Ok(Some(WsMessage::Binary(acc))),
                            };
                        }
                        self.fragmented = Some((kind, acc));
                    }
                }
                continue;
            }

            let read = self.reader.read_buf(&mut self.buf).await?;
            if read == 0 {
                if self.buf.is_empty() && self.fragmented.is_none() {
                    return Ok(None);
                }
                return Err(WsProtoError::ProtocolError(
                    "unexpected EOF in WebSocket frame",
                ));
            }
        }
    }
}

/// Encode and write a single RFC 6455 WebSocket frame.
pub async fn write_frame<W: AsyncWrite + Unpin>(
    writer: &mut W,
    fin: bool,
    opcode: OpCode,
    mask_key: Option<[u8; 4]>,
    payload: &[u8],
) -> std::io::Result<()> {
    let mut header = Vec::with_capacity(14);
    let b0 = (if fin { 0x80 } else { 0x00 }) | (opcode as u8);
    header.push(b0);

    let mask_bit = if mask_key.is_some() { 0x80u8 } else { 0x00u8 };
    let len = payload.len();
    if len <= 125 {
        header.push(mask_bit | (len as u8));
    } else if len <= 65_535 {
        header.push(mask_bit | 126);
        header.extend_from_slice(&(len as u16).to_be_bytes());
    } else {
        header.push(mask_bit | 127);
        header.extend_from_slice(&(len as u64).to_be_bytes());
    }

    if let Some(mask) = mask_key {
        header.extend_from_slice(&mask);
        writer.write_all(&header).await?;
        let mut masked_payload = payload.to_vec();
        for (i, byte) in masked_payload.iter_mut().enumerate() {
            *byte ^= mask[i & 3];
        }
        writer.write_all(&masked_payload).await?;
    } else {
        writer.write_all(&header).await?;
        if !payload.is_empty() {
            writer.write_all(payload).await?;
        }
    }
    writer.flush().await
}

pub async fn write_text<W: AsyncWrite + Unpin>(writer: &mut W, text: &str) -> std::io::Result<()> {
    write_frame(writer, true, OpCode::Text, None, text.as_bytes()).await
}

pub async fn write_binary<W: AsyncWrite + Unpin>(
    writer: &mut W,
    data: &[u8],
) -> std::io::Result<()> {
    write_frame(writer, true, OpCode::Binary, None, data).await
}

pub async fn write_ping<W: AsyncWrite + Unpin>(writer: &mut W, data: &[u8]) -> std::io::Result<()> {
    let capped = &data[..data.len().min(MAX_CONTROL_PAYLOAD_BYTES)];
    write_frame(writer, true, OpCode::Ping, None, capped).await
}

pub async fn write_pong<W: AsyncWrite + Unpin>(writer: &mut W, data: &[u8]) -> std::io::Result<()> {
    let capped = &data[..data.len().min(MAX_CONTROL_PAYLOAD_BYTES)];
    write_frame(writer, true, OpCode::Pong, None, capped).await
}

pub async fn write_close<W: AsyncWrite + Unpin>(
    writer: &mut W,
    code: u16,
    reason: &str,
) -> std::io::Result<()> {
    let mut payload = Vec::with_capacity(2 + reason.len().min(123));
    payload.extend_from_slice(&code.to_be_bytes());
    let mut end = reason.len().min(MAX_CONTROL_PAYLOAD_BYTES - 2);
    while end > 0 && !reason.is_char_boundary(end) {
        end -= 1;
    }
    payload.extend_from_slice(&reason.as_bytes()[..end]);
    write_frame(writer, true, OpCode::Close, None, &payload).await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rfc3174_sha1_and_rfc6455_accept_key() {
        // RFC 3174 test vectors
        let empty = sha1_digest(b"");
        assert_eq!(
            hex::encode(empty),
            "da39a3ee5e6b4b0d3255bfef95601890afd80709"
        );
        let abc = sha1_digest(b"abc");
        assert_eq!(hex::encode(abc), "a9993e364706816aba3e25717850c26c9cd0d89d");

        // RFC 6455 Section 1.3 handshake key test vector
        assert_eq!(
            compute_accept_key("dGhlIHNhbXBsZSBub25jZQ=="),
            "s3pPLMBiTxaQ9kYGzzhZRbK+xOo="
        );
    }

    #[test]
    fn handshake_validation_checks_headers() {
        let mut headers = HeaderMap::new();
        headers.insert(header::CONNECTION, HeaderValue::from_static("Upgrade"));
        headers.insert(header::UPGRADE, HeaderValue::from_static("websocket"));
        headers.insert("sec-websocket-version", HeaderValue::from_static("13"));
        headers.insert(
            "sec-websocket-key",
            HeaderValue::from_static("dGhlIHNhbXBsZSBub25jZQ=="),
        );
        let accept = validate_handshake(&Method::GET, &headers).unwrap();
        assert_eq!(accept.accept_key, "s3pPLMBiTxaQ9kYGzzhZRbK+xOo=");

        // Wrong method
        assert!(validate_handshake(&Method::POST, &headers).is_err());

        // Wrong version
        let mut bad_ver = headers.clone();
        bad_ver.insert("sec-websocket-version", HeaderValue::from_static("8"));
        assert!(validate_handshake(&Method::GET, &bad_ver).is_err());

        // Invalid key length
        let mut bad_key = headers.clone();
        bad_key.insert("sec-websocket-key", HeaderValue::from_static("YWJj"));
        assert!(validate_handshake(&Method::GET, &bad_key).is_err());
    }

    #[tokio::test]
    async fn frame_codec_lengths_fragmentation_and_errors() {
        // 1. Masked 7-bit, 16-bit, and 64-bit frames
        let mask = [0x37, 0xfa, 0x21, 0x3d];
        let mut wire = Vec::new();
        write_frame(&mut wire, true, OpCode::Text, Some(mask), b"hello")
            .await
            .unwrap();
        let med = vec![b'a'; 300];
        write_frame(&mut wire, true, OpCode::Binary, Some(mask), &med)
            .await
            .unwrap();
        let big = vec![b'b'; 70_000];
        write_frame(&mut wire, true, OpCode::Binary, Some(mask), &big)
            .await
            .unwrap();

        let mut reader = WsFrameReader::new(std::io::Cursor::new(wire), 128 * 1024, true);
        assert_eq!(
            reader.next_message().await.unwrap(),
            Some(WsMessage::Text("hello".into()))
        );
        assert_eq!(
            reader.next_message().await.unwrap(),
            Some(WsMessage::Binary(med))
        );
        assert_eq!(
            reader.next_message().await.unwrap(),
            Some(WsMessage::Binary(big))
        );
        assert_eq!(reader.next_message().await.unwrap(), None);

        // 2. Fragmented text + interleaved ping
        let mut frag_wire = Vec::new();
        write_frame(&mut frag_wire, false, OpCode::Text, Some(mask), b"hel")
            .await
            .unwrap();
        write_frame(&mut frag_wire, true, OpCode::Ping, Some(mask), b"p")
            .await
            .unwrap();
        write_frame(
            &mut frag_wire,
            true,
            OpCode::Continuation,
            Some(mask),
            b"lo!",
        )
        .await
        .unwrap();

        let mut frag_reader = WsFrameReader::new(std::io::Cursor::new(frag_wire), 1024, true);
        assert_eq!(
            frag_reader.next_message().await.unwrap(),
            Some(WsMessage::Ping(b"p".to_vec()))
        );
        assert_eq!(
            frag_reader.next_message().await.unwrap(),
            Some(WsMessage::Text("hello!".into()))
        );

        // 3. Oversized payload -> Close 1009
        let mut huge_wire = Vec::new();
        write_frame(
            &mut huge_wire,
            true,
            OpCode::Text,
            Some(mask),
            &[b'x'; 2048],
        )
        .await
        .unwrap();
        let mut strict_reader = WsFrameReader::new(std::io::Cursor::new(huge_wire), 1024, true);
        let err = strict_reader.next_message().await.unwrap_err();
        assert_eq!(err.close_code(), 1009);

        // 4. Unmasked client frame -> Close 1002
        let mut unmasked = Vec::new();
        write_frame(&mut unmasked, true, OpCode::Text, None, b"bad")
            .await
            .unwrap();
        let mut masked_reader = WsFrameReader::new(std::io::Cursor::new(unmasked), 1024, true);
        let err = masked_reader.next_message().await.unwrap_err();
        assert_eq!(err.close_code(), 1002);
    }
}
