use crate::*;

// ——— Connection —————————————————————————————————————————————————————————————————————————————————————————————————————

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

