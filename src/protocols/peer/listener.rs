use crate::*;

// ——— Listener ———————————————————————————————————————————————————————————————————————————————————————————————————————

impl Peer {
    pub async fn listener(&mut self) -> Result<(), anyhow::Error> {
        loop { 
            self.connection.read(4).await?;
            let msg_len = u32::from_be_bytes(self.connection.buffer[0..4].try_into().unwrap()) as usize;
            self.connection.read(4 + msg_len as usize).await?;

            let msg_type = self.connection.buffer[4];
            let msg = &self.connection.buffer[5..(4 + msg_len)];

            match msg_type {

                // Choke
                // do nothing
                0 => {
                    println!("Choked");
                    self.block_idx = self.block_idx.saturating_sub(self.pipeline);
                    self.connection.clean_buf(4 + msg_len);
                }

                // Unchoke
                // next block
                // TODO: dynamic pipelining
                1 => {
                    println!("Unchoked");

                    for _ in 0..self.pipeline {
                        self.request_next_block().await;
                    }

                    self.connection.clean_buf(4 + msg_len);
                }

                // Have
                // update self.have
                4 => {
                    let piece_idx = u32::from_be_bytes(msg.try_into().unwrap()) as usize;
                    self.have.one(piece_idx);
                    println!("Have received ({} pieces)", self.have.total().separate_with_commas());
                    self.connection.clean_buf(4 + msg_len);
                }

                // Bitfield
                // merge self.have
                5 => {
                    self.have.merge(msg);
                    println!("Bitfield received ({} pieces)", self.have.total().separate_with_commas());

                    let mut req: Vec<u8> = Vec::new();
                    req.extend_from_slice(&1u32.to_be_bytes());  // msg_len
                    req.extend_from_slice(&2u8.to_be_bytes());   // msg_type - interested
                    self.connection.stream.write_all(&req).await?;
                    println!("Sent interest");

                    self.connection.clean_buf(4 + msg_len);
                }

                // Piece
                7 => {
                    let piece_idx_recv = u32::from_be_bytes(msg[0..4].try_into().unwrap());
                    let begin_recv = u32::from_be_bytes(msg[4..8].try_into().unwrap());
                    let block = &msg[8..];
                    let block_idx = begin_recv / block.len() as u32;
                    println!("Block received: {}, {}, {}", piece_idx_recv, block_idx, block.len());

                    // Update piece buffer
                    self.piece_buf.extend_from_slice(block);    // TODO: don't push, insert at the right slice

                    // If piece done
                    if self.piece_buf.len() == self.piece_len() {

                        // Verify piece
                        let piece_hash: [u8; 20] = Sha1::digest(&self.piece_buf).into();
                        if piece_hash != self.torrent.piece_hashes[self.piece_idx] {
                            return Err(anyhow!("Piece hashes don't match").into());
                            // later have a better system of who handles that messed up piece
                        }    

                        // Write to disk
                        std::fs::write(format!("pieces/{}.piece", self.piece_idx), &self.piece_buf).unwrap();

                        // Update residuals
                        let mut status = self.status.lock().await;
                        status.done.one(self.piece_idx);
                        status.working.zero(self.piece_idx);

                        self.piece_buf = Vec::with_capacity(self.torrent.piece_length);
                        self.piece_idx = usize::MAX;
                        self.block_idx = usize::MAX;

                        self.piece_done.notify_one();
                    }

                    // Next block
                    self.request_next_block().await;
                    self.connection.clean_buf(4 + msg_len);
                }

                // Unknown
                _ => {
                    println!("{:?}", &self.connection.buffer[..self.connection.buffer_len]);
                    panic!("Unknown message type: {}", msg_type)
                }
            };
        }
    }
}

