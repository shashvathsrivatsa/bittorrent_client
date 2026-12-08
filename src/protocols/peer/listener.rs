use crate::*;

// ——— Listener ———————————————————————————————————————————————————————————————————————————————————————————————————————

pub async fn listener(mut connection: Connection, peer: &Arc<Mutex<Peer>>) -> Result<(), anyhow::Error> {
    loop {
        connection.read(4).await?;
        let msg_len = u32::from_be_bytes(connection.buffer[0..4].try_into().unwrap()) as usize;
        connection.read(4 + msg_len as usize).await?;

        let msg_type = connection.buffer[4];
        let msg = if msg_len == 1 {
            &[]
        } else {
            &connection.buffer[5..(4 + msg_len)]
        };
        let mut peer = peer.lock().await;

        match msg_type {

            // Choke
            // do nothing
            0 => {
                writeln!(&peer.log, "Choked")?;
                peer.block_idx = peer.block_idx.saturating_sub(peer.pipeline);
                connection.clean_buf(4 + msg_len);
            }

            // Unchoke
            // next block
            // TODO: dynamic pipelining
            1 => {
                writeln!(&peer.log, "Unchoked")?;

                for _ in 0..peer.pipeline {
                    peer.request_next_block().await?;
                }

                connection.clean_buf(4 + msg_len);
            }

            // Have
            // update self.have
            4 => {
                let piece_idx = u32::from_be_bytes(msg.try_into().unwrap()) as usize;
                peer.have.one(piece_idx);
                writeln!(&peer.log, "Have added ({} pieces)", peer.have.total().separate_with_commas())?;
                connection.clean_buf(4 + msg_len);
            }

            // Bitfield
            // merge self.have
            5 => {
                peer.have.merge(msg);
                writeln!(&peer.log, "Bitfield merged ({} pieces)", peer.have.total().separate_with_commas())?;
                peer.peer_ready.notify_one();

                let mut req: Vec<u8> = Vec::new();
                req.extend_from_slice(&1u32.to_be_bytes());  // msg_len
                req.extend_from_slice(&2u8.to_be_bytes());   // msg_type - interested
                connection.writer.lock().await.write_all(&req).await?;
                writeln!(&peer.log, "Sent interest")?;

                connection.clean_buf(4 + msg_len);
            }

            // Piece
            7 => {
                let piece_idx_recv = u32::from_be_bytes(msg[0..4].try_into().unwrap());
                let begin_recv = u32::from_be_bytes(msg[4..8].try_into().unwrap());
                let block = &msg[8..];
                let block_idx = begin_recv / 16384;
                writeln!(&peer.log, "Block received: {}, {}, {}", piece_idx_recv, block_idx, block.len())?;

                // Update piece buffer
                peer.piece_buf.extend_from_slice(block);    // TODO: don't push, insert at the right slice

                // If piece done
                if peer.piece_buf.len() == peer.piece_len() {

                    // Verify piece
                    let piece_hash: [u8; 20] = Sha1::digest(&peer.piece_buf).into();
                    if piece_hash != peer.torrent.piece_hashes[peer.piece_idx] {
                        return Err(anyhow!("Piece {} hashes don't match", peer.piece_idx).into());
                        // later have a better system of who handles that messed up piece
                    }    

                    // Write to disk
                    std::fs::write(format!("pieces/{}.piece", peer.piece_idx), &peer.piece_buf).unwrap();
                    println!("Piece {} saved (by {})", peer.piece_idx, peer.peer_id);

                    // Update residuals
                    let mut status = peer.status.lock().await;
                    status.done.one(peer.piece_idx);
                    status.working.zero(peer.piece_idx);
                    drop(status);

                    peer.piece_buf = Vec::with_capacity(peer.torrent.piece_length);
                    peer.piece_idx = usize::MAX;
                    peer.block_idx = usize::MAX;

                    peer.piece_done.notify_one();
                }

                // Next block
                peer.request_next_block().await?;
                connection.clean_buf(4 + msg_len);
            }

            // Unknown
            _ => {
                println!("{}", peer.peer_id);
                println!("{:?}", &connection.buffer[..connection.buffer_len]);
                panic!("Unknown message type: {}", msg_type)
            }
        };
    }
}

