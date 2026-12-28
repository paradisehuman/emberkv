//! RESP2, the Redis protocol, as far as we need it.
//!
//! Parsers work on a buffer that may hold less or more than one message. They
//! return `Ok(None)` if more bytes are needed, and otherwise the message and its
//! length, so that the caller can remove it from the buffer.

use crate::record::{MAX_KEY_LEN, MAX_VALUE_LEN};

/// Longest accepted command, so that a client can't make us buffer forever.
pub const MAX_COMMAND_LEN: usize = MAX_VALUE_LEN + 2 * MAX_KEY_LEN;
const MAX_ARGS: usize = 1024;

#[derive(Debug, PartialEq, Eq, thiserror::Error)]
#[error("Protocol error: {0}")]
pub struct ProtocolError(&'static str);

type Parsed<T> = Result<Option<(T, usize)>, ProtocolError>;

#[derive(Debug, PartialEq, Eq)]
pub enum Reply<'a> {
    Simple(&'a [u8]),
    Error(&'a [u8]),
    Integer(i64),
    Bulk(&'a [u8]),
    Null,
}

/// Parses a command: an array of bulk strings.
pub fn parse_command(buf: &[u8]) -> Parsed<Vec<&[u8]>> {
    let Some((count, mut pos)) = parse_length(buf, 0, b'*')? else {
        return Ok(None);
    };
    if !(1..=MAX_ARGS).contains(&count) {
        return Err(ProtocolError("invalid number of arguments"));
    }
    let mut args = Vec::with_capacity(count);
    let mut total = 0;
    for _ in 0..count {
        let Some((len, start)) = parse_length(buf, pos, b'$')? else {
            return Ok(None);
        };
        // Checked before the argument has arrived: we'd have to buffer it.
        total += len;
        if total > MAX_COMMAND_LEN {
            return Err(ProtocolError("command is too long"));
        }
        let Some(arg) = parse_bulk_body(buf, start, len)? else {
            return Ok(None);
        };
        args.push(arg);
        pos = start + len + 2;
    }
    Ok(Some((args, pos)))
}

/// Parses any reply that our server sends.
pub fn parse_reply(buf: &[u8]) -> Parsed<Reply<'_>> {
    if buf.starts_with(b"$") && !b"$-1\r\n".starts_with(&buf[..buf.len().min(5)]) {
        let Some((len, start)) = parse_length(buf, 0, b'$')? else {
            return Ok(None);
        };
        let body = parse_bulk_body(buf, start, len)?;
        return Ok(body.map(|body| (Reply::Bulk(body), start + len + 2)));
    }
    let Some(end) = find_line_end(buf) else {
        return Ok(None);
    };
    let line = &buf[1..end];
    let reply = match buf[0] {
        b'+' => Reply::Simple(line),
        b'-' => Reply::Error(line),
        b'$' => Reply::Null,
        b':' => std::str::from_utf8(line)
            .ok()
            .and_then(|digits| digits.parse().ok())
            .map(Reply::Integer)
            .ok_or(ProtocolError("invalid integer"))?,
        _ => return Err(ProtocolError("unknown reply type")),
    };
    Ok(Some((reply, end + 2)))
}

pub fn write_command(out: &mut Vec<u8>, args: &[&[u8]]) {
    out.extend_from_slice(format!("*{}\r\n", args.len()).as_bytes());
    for arg in args {
        write_reply(out, &Reply::Bulk(arg));
    }
}

pub fn write_reply(out: &mut Vec<u8>, reply: &Reply<'_>) {
    match reply {
        Reply::Simple(line) => write_line(out, b'+', line),
        Reply::Error(line) => write_line(out, b'-', line),
        Reply::Integer(n) => write_line(out, b':', n.to_string().as_bytes()),
        Reply::Null => out.extend_from_slice(b"$-1\r\n"),
        Reply::Bulk(body) => {
            write_line(out, b'$', body.len().to_string().as_bytes());
            out.extend_from_slice(body);
            out.extend_from_slice(b"\r\n");
        }
    }
}

fn write_line(out: &mut Vec<u8>, kind: u8, line: &[u8]) {
    out.push(kind);
    // A line break would end the message early and desynchronize the client.
    out.extend(line.iter().map(|&byte| match byte {
        b'\r' | b'\n' => b' ',
        _ => byte,
    }));
    out.extend_from_slice(b"\r\n");
}

/// Parses a line such as `$12\r\n`. Returns the number and where the line ends.
fn parse_length(buf: &[u8], start: usize, kind: u8) -> Parsed<usize> {
    const MAX_DIGITS: usize = 9;
    let rest = &buf[start..];
    match rest.first() {
        None => return Ok(None),
        Some(&first) if first != kind => {
            return Err(ProtocolError("expected an array of bulk strings"));
        }
        Some(_) => {}
    }
    let digits = rest[1..].iter().take_while(|b| b.is_ascii_digit()).count();
    let line_end = &rest[1 + digits..];
    if digits > MAX_DIGITS || !b"\r\n".starts_with(&line_end[..line_end.len().min(2)]) {
        return Err(ProtocolError("invalid length"));
    }
    if line_end.len() < 2 {
        return Ok(None);
    }
    if digits == 0 {
        return Err(ProtocolError("invalid length"));
    }
    let number = rest[1..=digits]
        .iter()
        .fold(0, |n, digit| n * 10 + usize::from(digit - b'0'));
    Ok(Some((number, start + 1 + digits + 2)))
}

/// Returns the `len` bytes at `start` if they and the line break have arrived.
fn parse_bulk_body(buf: &[u8], start: usize, len: usize) -> Result<Option<&[u8]>, ProtocolError> {
    let end = start + len;
    if buf.len() < end + 2 {
        return Ok(None);
    }
    if &buf[end..end + 2] != b"\r\n" {
        return Err(ProtocolError("expected a line break after a bulk string"));
    }
    Ok(Some(&buf[start..end]))
}

fn find_line_end(buf: &[u8]) -> Option<usize> {
    buf.windows(2).position(|pair| pair == b"\r\n")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_a_command_and_reports_its_length() {
        let buf = b"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$2\r\n\r\n\r\n*1\r\n";
        let (args, len) = parse_command(buf).unwrap().unwrap();
        assert_eq!(args, [&b"SET"[..], b"k", b"\r\n"]);
        assert_eq!(&buf[len..], b"*1\r\n");
    }

    #[test]
    fn asks_for_more_bytes_at_every_possible_cut() {
        let buf = b"*2\r\n$3\r\nGET\r\n$3\r\nkey\r\n";
        for len in 0..buf.len() {
            assert_eq!(parse_command(&buf[..len]), Ok(None), "{len}");
        }
    }

    #[test]
    fn rejects_malformed_commands() {
        for bad in [
            "GET key\r\n",                    // inline commands are not supported
            "*x\r\n",                         // not a number
            "*-1\r\n",                        // negative
            "*+1\r\n",                        // sign
            "*0\r\n",                         // no command name
            "*99999999\r\n",                  // too many arguments
            "*1\r\n:3\r\n",                   // not a bulk string
            "*1\r\n$999999999999\r\n",        // too long
            "*1\r\n$3\r\nGETxx",              // no line break after the argument
            "*11111111111111111111111111111", // endless number
        ] {
            assert!(parse_command(bad.as_bytes()).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn a_command_may_not_exceed_the_total_limit() {
        // Each argument alone is fine, but together they are too much.
        let half = MAX_COMMAND_LEN / 2 + 1;
        let mut buf = format!("*3\r\n${half}\r\n").into_bytes();
        buf.resize(buf.len() + half, b'x');
        buf.extend_from_slice(format!("\r\n${half}\r\n").as_bytes());
        assert!(parse_command(&buf).is_err());
    }

    #[test]
    fn commands_round_trip() {
        let mut buf = Vec::new();
        write_command(&mut buf, &[b"SET", b"", b"\0\xff\r\n"]);
        let (args, len) = parse_command(&buf).unwrap().unwrap();
        assert_eq!(args, [&b"SET"[..], b"", b"\0\xff\r\n"]);
        assert_eq!(len, buf.len());
    }

    #[test]
    fn replies_round_trip_and_detect_every_cut() {
        for reply in [
            Reply::Simple(b"OK"),
            Reply::Error(b"ERR no"),
            Reply::Integer(-42),
            Reply::Bulk(b""),
            Reply::Bulk(b"a\r\nb"),
            Reply::Null,
        ] {
            let mut buf = Vec::new();
            write_reply(&mut buf, &reply);
            for len in 0..buf.len() {
                assert_eq!(parse_reply(&buf[..len]), Ok(None), "{reply:?}");
            }
            let len = buf.len();
            assert_eq!(parse_reply(&buf), Ok(Some((reply, len))));
        }
    }

    /// A line break inside an error message would desynchronize the client.
    #[test]
    fn line_breaks_in_messages_are_replaced() {
        let mut buf = Vec::new();
        write_reply(&mut buf, &Reply::Error(b"ERR a\r\n+OK"));
        assert_eq!(buf, b"-ERR a  +OK\r\n");
    }
}
