//! A simple blocking client for the server.

use std::io::{self, Read, Write};
use std::net::{TcpStream, ToSocketAddrs};

use crate::resp::{self, Reply};

#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum ClientError {
    #[error("connection failed: {0}")]
    Io(#[from] io::Error),
    /// The server understood the command but could not execute it.
    #[error("{0}")]
    Server(String),
    #[error("the server sent an unexpected reply")]
    UnexpectedReply,
}

type Result<T> = std::result::Result<T, ClientError>;

pub struct Client {
    stream: TcpStream,
    buf: Vec<u8>,
}

impl Client {
    pub fn connect(addr: impl ToSocketAddrs) -> Result<Client> {
        let stream = TcpStream::connect(addr)?;
        stream.set_nodelay(true)?;
        Ok(Client {
            stream,
            buf: Vec::new(),
        })
    }

    pub fn get(&mut self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        self.call(&[b"GET", key], |reply| match reply {
            Reply::Bulk(value) => Some(Some(value.to_vec())),
            Reply::Null => Some(None),
            _ => None,
        })
    }

    pub fn set(&mut self, key: &[u8], value: &[u8]) -> Result<()> {
        self.call(&[b"SET", key, value], expect_ok)
    }

    /// Removes a key. Returns whether it existed.
    pub fn delete(&mut self, key: &[u8]) -> Result<bool> {
        self.call(&[b"DEL", key], |reply| match reply {
            Reply::Integer(deleted) => Some(deleted > 0),
            _ => None,
        })
    }

    pub fn compact(&mut self) -> Result<()> {
        self.call(&[b"COMPACT"], expect_ok)
    }

    /// Statistics as `name:value` lines.
    pub fn info(&mut self) -> Result<String> {
        self.call(&[b"INFO"], |reply| match reply {
            Reply::Bulk(text) => String::from_utf8(text.to_vec()).ok(),
            _ => None,
        })
    }

    /// Sends a command and converts the reply. `convert` returns `None` if the
    /// reply makes no sense for the command.
    fn call<T>(&mut self, args: &[&[u8]], convert: impl Fn(Reply<'_>) -> Option<T>) -> Result<T> {
        self.buf.clear();
        resp::write_command(&mut self.buf, args);
        self.stream.write_all(&self.buf)?;

        self.buf.clear();
        let mut chunk = [0; 16 * 1024];
        loop {
            let parsed = resp::parse_reply(&self.buf).map_err(|_| ClientError::UnexpectedReply)?;
            match parsed {
                Some((Reply::Error(message), _)) => {
                    let message = String::from_utf8_lossy(message);
                    let message = message.strip_prefix("ERR ").unwrap_or(&message);
                    return Err(ClientError::Server(message.into()));
                }
                Some((reply, _)) => return convert(reply).ok_or(ClientError::UnexpectedReply),
                None => {}
            }
            match self.stream.read(&mut chunk)? {
                0 => return Err(io::Error::from(io::ErrorKind::UnexpectedEof).into()),
                n => self.buf.extend_from_slice(&chunk[..n]),
            }
        }
    }
}

fn expect_ok(reply: Reply<'_>) -> Option<()> {
    (reply == Reply::Simple(b"OK")).then_some(())
}
