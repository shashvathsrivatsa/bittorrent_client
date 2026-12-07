use crate::*;

// ——— Download ———————————————————————————————————————————————————————————————————————————————————————————————————————

impl Peer {
    pub async fn download(&mut self) -> Result<(), anyhow::Error> {
        loop {

            // Download all incomplete pieces
            loop {
                let mut status = self.status.lock().await;
                if status.incomplete_pieces.len() == 0 { break; }
                let (piece_idx, piece_buf) = status.incomplete_pieces.pop().unwrap();
                drop(status);

                if self.have.get(piece_idx) != 0 { 
                    self.piece_buf = piece_buf;
                    self.piece_idx = piece_idx;
                    self.block_idx = 0;

                    self.request_next_block().await;
                    self.piece_done.notified().await;
                }
            }

            // Get next piece
            let status = self.status.lock().await;

            let next_piece = (0..(self.have.len() * 8)).position(|piece_idx| {
                let piece_done = status.done.get(piece_idx);
                let piece_working = status.working.get(piece_idx);
                let piece_have = self.have.get(piece_idx);
                piece_done == 0 && piece_working == 0 && piece_have == 1
            });

            drop(status);

            // Download next piece
            match next_piece {
                Some(piece_idx) => {
                    self.status.lock().await.working.one(piece_idx);
                    self.piece_idx = piece_idx;
                    self.block_idx = 0;

                    self.request_next_block().await;
                    self.piece_done.notified().await;
                }
                None => return Ok(())    // Content done
            }
        }
    }

    pub async fn request_next_block(&mut self) {
        let max_req = 16384;    // later experiment with max request size

        // Piece not started
        if self.piece_idx == usize::MAX { return; }

        // Piece done
        let block_count = (self.piece_len() as f64 / 16384.0).ceil() as usize;
        if self.block_idx == block_count - 1 { return; }

        // Send request
        let length = (self.torrent.piece_length - (self.block_idx * max_req)).min(max_req);

        let mut req: Vec<u8> = Vec::new();
        req.extend_from_slice(&13u32.to_be_bytes());                                     // msg_length
        req.extend_from_slice(&6u8.to_be_bytes());                                       // msg_type - request
        req.extend_from_slice(&(self.piece_idx as u32).to_be_bytes());                   // piece index
        req.extend_from_slice(&(self.block_idx as u32 * max_req as u32).to_be_bytes());  // begin
        req.extend_from_slice(&(length as u32).to_be_bytes());                           // length
        self.connection.stream.write_all(&req).await.unwrap();
        println!("Sent request: {}, {}", self.piece_idx, self.block_idx);

        self.block_idx += 1;
    }
}
