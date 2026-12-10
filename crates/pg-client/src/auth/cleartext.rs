//! Cleartext password authentication (client → server).

use crate::protocol::FrontendMessage;

use crate::auth::{AuthError, Codec};
use crate::config::{zeroize_bytes, Config};
use crate::transport::AsyncTransport;

/// Send the password in cleartext to the server.
pub async fn auth<T: AsyncTransport>(
    transport: &mut T,
    codec: &mut Codec,
    config: &Config,
) -> Result<(), AuthError> {
    let password = config.get_password().ok_or(AuthError::PasswordRequired)?;
    let mut pw_bytes = password.as_bytes().to_vec();
    let msg = FrontendMessage::PasswordMessage {
        password: std::mem::take(&mut pw_bytes),
    };
    let res = codec.send(transport, &msg).await;
    // Best-effort wipe of password bytes in the local message and codec write buffer.
    if let FrontendMessage::PasswordMessage { mut password } = msg {
        zeroize_bytes(&mut password);
    }
    codec.clear_and_zeroize_write_buf();
    res
}
