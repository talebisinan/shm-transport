//! Sends one request to the `server` example and prints the response.

use shm_transport::Connection;

fn main() -> shm_transport::Result<()> {
    let mut connection = Connection::connect("/tmp/greeter.sock")?;
    let mut response = Vec::new();
    connection.call(b"Ada", &mut response)?;
    println!("{}", String::from_utf8_lossy(&response));
    Ok(())
}
