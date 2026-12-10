use std::net::ToSocketAddrs;
use std::time::Duration;

use super::{AsyncTransport, TransportError};

/// Native (blocking) TCP transport for non-WASI integration testing.
///
/// This is gated behind the `test-native` feature. It uses `std::net::TcpStream`
/// and performs blocking I/O inside `async fn` bodies. This is acceptable for
/// tests because the futures are polled to completion synchronously in the test
/// executor.
#[cfg(feature = "test-native")]
#[derive(Debug)]
pub struct NativeTcpTransport {
    pub(crate) stream: std::net::TcpStream,
}

#[cfg(feature = "test-native")]
impl NativeTcpTransport {
    /// Connect to a PostgreSQL server using a blocking TCP stream.
    pub fn connect(host: &str, port: u16) -> Result<Self, TransportError> {
        let stream =
            std::net::TcpStream::connect((host, port)).map_err(TransportError::from_io_error)?;
        Self::configure_stream(stream)
    }

    /// Connect with an optional timeout.
    pub fn connect_with_timeout(
        host: &str,
        port: u16,
        timeout: Option<Duration>,
    ) -> Result<Self, TransportError> {
        let stream = match timeout {
            Some(dur) => {
                let addrs: Vec<_> = (host, port)
                    .to_socket_addrs()
                    .map_err(|_| TransportError::DnsResolutionFailed {
                        host: host.to_string(),
                    })?
                    .collect();
                if addrs.is_empty() {
                    return Err(TransportError::DnsResolutionFailed {
                        host: host.to_string(),
                    });
                }
                let mut last_err = None;
                let mut connected = None;
                for addr in addrs {
                    match std::net::TcpStream::connect_timeout(&addr, dur) {
                        Ok(s) => {
                            connected = Some(s);
                            break;
                        }
                        Err(e) => last_err = Some(e),
                    }
                }
                match connected {
                    Some(s) => s,
                    None => {
                        return Err(TransportError::from_io_error(last_err.unwrap_or_else(
                            || {
                                std::io::Error::new(
                                    std::io::ErrorKind::NotConnected,
                                    "connect failed",
                                )
                            },
                        )));
                    }
                }
            }
            None => {
                std::net::TcpStream::connect((host, port)).map_err(TransportError::from_io_error)?
            }
        };
        Self::configure_stream(stream)
    }

    fn configure_stream(stream: std::net::TcpStream) -> Result<Self, TransportError> {
        stream
            .set_nonblocking(false)
            .map_err(TransportError::from_io_error)?;
        // Disable Nagle's algorithm — the PostgreSQL wire protocol sends
        // many small messages and expects them to be delivered promptly.
        stream
            .set_nodelay(true)
            .map_err(TransportError::from_io_error)?;
        Ok(Self { stream })
    }
}

#[cfg(feature = "test-native")]
impl Drop for NativeTcpTransport {
    fn drop(&mut self) {
        // Best-effort: shut down the socket synchronously so the server
        // receives a TCP FIN promptly.
        let _ = self.stream.shutdown(std::net::Shutdown::Both);
    }
}

#[cfg(feature = "test-native")]
impl AsyncTransport for NativeTcpTransport {
    async fn read(&mut self, buf: &mut [u8]) -> Result<usize, TransportError> {
        use std::io::Read;
        self.stream.read(buf).map_err(TransportError::from_io_error)
    }

    async fn write(&mut self, buf: &[u8]) -> Result<usize, TransportError> {
        use std::io::Write;
        self.stream
            .write(buf)
            .map_err(TransportError::from_io_error)
    }

    async fn write_all(&mut self, buf: &[u8]) -> Result<(), TransportError> {
        use std::io::Write;
        self.stream
            .write_all(buf)
            .map_err(TransportError::from_io_error)
    }

    async fn read_exact(&mut self, buf: &mut [u8]) -> Result<(), TransportError> {
        use std::io::Read;
        self.stream
            .read_exact(buf)
            .map_err(TransportError::from_io_error)
    }

    async fn flush(&mut self) -> Result<(), TransportError> {
        use std::io::Write;
        self.stream.flush().map_err(TransportError::from_io_error)
    }

    async fn shutdown(&mut self) -> Result<(), TransportError> {
        self.stream
            .shutdown(std::net::Shutdown::Both)
            .map_err(TransportError::from_io_error)
    }
}
