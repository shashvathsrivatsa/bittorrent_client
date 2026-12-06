use crate::*;

// ——— Peer Handshake —————————————————————————————————————————————————————————————————————————————————————————————————

pub struct Connection {
    pub ip: SocketAddr,
    pub stream: TcpStream,
    pub buffer: [u8; 32_768],
    pub buffer_len: usize,
}

impl Connection {
    pub fn new(ip: SocketAddr, stream: TcpStream) -> Self {
        Connection { ip, stream, buffer: [ 0u8; 32_768 ], buffer_len: 0 }
    }

    pub async fn read(&mut self, bytes: usize) -> Result<(), anyhow::Error> {
        while self.buffer_len < bytes {
            let read = timeout(
                Duration::from_secs(5),
                self.stream.read(&mut self.buffer[self.buffer_len..]),
            ).await??;

            if read == 0 { return Err(anyhow!("Connection closed")); }
            self.buffer_len += read;
        }

        Ok(())
    }

    pub fn clean_buf(&mut self, used_bytes: usize) {
        (0..used_bytes).for_each(|i| self.buffer[i] = 0);
        (used_bytes..self.buffer_len).for_each(|i| self.buffer[i - used_bytes] = self.buffer[i]);
        self.buffer_len -= used_bytes;
    }
}

pub async fn peer_handshake(
    peer: SocketAddr,
    info_hash: &[u8],
    peer_id: &[u8],
) -> Result<Connection, anyhow::Error> {
    let stream = timeout(Duration::from_secs(5), TcpStream::connect(peer)).await??;
    let mut connection = Connection::new(peer, stream);

    let mut req: Vec<u8> = Vec::new();
    req.extend_from_slice(&19u8.to_be_bytes());               // length prefix
    req.extend_from_slice("BitTorrent protocol".as_bytes());  // protocol
    req.extend_from_slice(&0u64.to_be_bytes());               // buffer
    req.extend_from_slice(info_hash);                         // info_hash
    req.extend_from_slice(peer_id);                           // peer_id
    connection.stream.write_all(&req).await?;

    // Handshake - receive
    connection.read(68).await?;
    let info_hash_recv: &[u8] = &connection.buffer[28..48];
    if info_hash_recv != info_hash { return Err(anyhow!("Malformed peer handshake response")); }

    println!("\x1b[0;32mHandshake successful\x1b[0m");
    connection.clean_buf(68);
    Ok(connection)
}
