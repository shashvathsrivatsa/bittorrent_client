use crate::*;

// ——— Download ———————————————————————————————————————————————————————————————————————————————————————————————————————

pub async fn downloader(peer: Arc<Mutex<Peer>>) -> Result<(), anyhow::Error> {
    let peer_ready = Arc::clone(&peer.lock().await.peer_ready);
    peer_ready.notified().await;

    loop {

        // Download all incomplete pieces
        loop {
            let mut peer = peer.lock().await;
            let mut status = peer.status.lock().await;
            if status.incomplete_pieces.len() == 0 { break; }
            let (piece_buf, piece_idx, block_idx) = status.incomplete_pieces.pop().unwrap();
            drop(status);

            if peer.have.get(piece_idx) != 0 { 
                writeln!(&peer.log, "Downloading incomplete pieces...")?;
                peer.piece_buf = piece_buf;
                peer.piece_idx = piece_idx;
                peer.block_idx = block_idx;

                peer.request_next_block().await?;

                let notify = peer.piece_done.clone();
                drop(peer);
                notify.notified().await;
            }
        }

        // Get next piece
        let mut peer = peer.lock().await;
        let mut status = peer.status.lock().await;

        let next_piece = (0..(peer.have.len() * 8)).position(|piece_idx| {
            let piece_done = status.done.get(piece_idx);
            let piece_working = status.working.get(piece_idx);
            let piece_have = peer.have.get(piece_idx);
            piece_done == 0 && piece_working == 0 && piece_have == 1
        });


        // Download next piece
        match next_piece {
            Some(piece_idx) => {
                status.working.one(piece_idx);
                drop(status);

                peer.piece_idx = piece_idx;
                peer.block_idx = 0;

                peer.request_next_block().await?;

                let notify = peer.piece_done.clone();
                drop(peer);
                notify.notified().await;
            }
            None => return Ok(())    // Content done
        }
    }
}

impl Peer {
    pub async fn request_next_block(&mut self) -> Result<(), anyhow::Error> {
        let max_req = 16384;    // later experiment with max request size

        // Piece not started
        if self.piece_idx == usize::MAX { return Ok(()); }

        // Piece done
        let block_count = (self.piece_len() as f64 / 16384.0).ceil() as usize;
        if self.block_idx == block_count { return Ok(()); }

        // Send request
        let length = (self.torrent.piece_length - (self.block_idx * max_req)).min(max_req);

        let mut req: Vec<u8> = Vec::new();
        req.extend_from_slice(&13u32.to_be_bytes());                                     // msg_length
        req.extend_from_slice(&6u8.to_be_bytes());                                       // msg_type - request
        req.extend_from_slice(&(self.piece_idx as u32).to_be_bytes());                   // piece index
        req.extend_from_slice(&(self.block_idx as u32 * max_req as u32).to_be_bytes());  // begin
        req.extend_from_slice(&(length as u32).to_be_bytes());                           // length
        self.writer.lock().await.write_all(&req).await.unwrap();
        writeln!(&self.log, "Sent request: {}, {}", self.piece_idx, self.block_idx)?;

        self.block_idx += 1;
        Ok(())
    }
}
