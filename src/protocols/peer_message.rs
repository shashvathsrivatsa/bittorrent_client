use crate::*;

// ——— Peer Message ———————————————————————————————————————————————————————————————————————————————————————————————————

pub async fn peer_message(
    torrent: &Torrent,
    connection: &mut Connection,
) -> Result<(), anyhow::Error> {
    println!();
    println!("Peer IP: {}", connection.ip);
    println!("Peer location: {}", connection.ip.geolocate());

    // State
    let mut bitfield: Vec<u8> = Vec::new();
    let mut received: Vec<u8> = Vec::new();

    let mut peer_state = PeerState {
        piece_buf: Vec::with_capacity(torrent.piece_length),
        piece_index: 0,
        block_index: 0,
        bytes_recv: 0,
        timestamp_reset: Instant::now(),
    };

    // Message
    // ↓ Bitfield, ↑ Interest, ↓ Unchoke, ↑ Request, ↓ Piece, (↑ Request, ↓ Piece)...
    loop { 
        connection.read(4).await?;
        let msg_length = u32::from_be_bytes(connection.buffer[0..4].try_into().unwrap()) as usize;
        connection.read(4 + msg_length as usize).await?;

        let msg_type = connection.buffer[4];
        let msg = &connection.buffer[5..(4 + msg_length)];

        match msg_type {

            // Choke
            0 => {
                println!("Choked");
                connection.clean_buf(4 + msg_length);
            }

            // Unchoke
            1 => {
                println!("Unchoked");

                for _ in 0..1 {
                    next_block(torrent, &mut peer_state, &mut connection.stream).await;
                }

                peer_state.timestamp_reset = Instant::now();
                connection.clean_buf(4 + msg_length);
            }

            // Have
            4 => {
                if bitfield.len() == 0 { eprintln!("Bitfield not received yet"); }

                let piece_index = u32::from_be_bytes(msg.try_into().unwrap());
                let byte_index = (piece_index / 8) as usize;
                let bit_pos = 7 - (piece_index % 8);
                let mask = 1 << bit_pos;
                bitfield[byte_index] |= mask;

                println!(
                    "Have received ({} pieces)",
                    bitfield.iter().map(|byte| byte.count_ones()).sum::<u32>().separate_with_commas()
                );

                connection.clean_buf(4 + msg_length);
            }

            // Bitfield
            5 => {
                bitfield = msg.to_vec();
                received = vec![0u8; bitfield.len()];

                println!(
                    "Bitfield received ({} pieces)",
                    bitfield.iter().map(|byte| byte.count_ones()).sum::<u32>().separate_with_commas()
                );

                let mut req: Vec<u8> = Vec::new();
                req.extend_from_slice(&1u32.to_be_bytes());  // msg_length
                req.extend_from_slice(&2u8.to_be_bytes());   // msg_type - interested
                connection.stream.write_all(&req).await?;
                println!("Sent interest");

                connection.clean_buf(4 + msg_length);
            }

            // Piece
            7 => {
                if received.len() == 0 { eprintln!("Received not initialized yet"); }

                let piece_index_recv = u32::from_be_bytes(msg[0..4].try_into().unwrap());
                let begin_recv = u32::from_be_bytes(msg[4..8].try_into().unwrap());
                let block = &msg[8..];
                println!(
                    "Block received: {}, {}, {}",
                    piece_index_recv,
                    begin_recv / block.len() as u32,
                    block.len(),
                );

                match handle_block(torrent, &mut peer_state, block) {
                    Ok(_) => (),
                    Err(e) => match e.as_str() {
                        "Content done" => return Ok(()),
                        _ => eprintln!("\x1b[0;31m{e}\x1b[0m"),
                    }
                }

                next_block(torrent, &mut peer_state, &mut connection.stream).await;
                connection.clean_buf(4 + msg_length);
            }

            // Unknown
            _ => {
                println!("{:?}", &connection.buffer[..connection.buffer_len]);
                panic!("Unknown message type: {}", msg_type)
            }
        };
    }
}

struct PeerState {
    piece_buf: Vec<u8>,
    piece_index: usize,
    block_index: usize,

    bytes_recv: usize,
    timestamp_reset: Instant,
}


fn handle_block(torrent: &Torrent, peer_state: &mut PeerState, block: &[u8]) -> Result<(), String> {
    peer_state.piece_buf.extend_from_slice(block);
    peer_state.bytes_recv += block.len();

    // Download speed
    if peer_state.timestamp_reset.elapsed().as_secs() >= 5 {
        std::fs::write(
            "speed",
            format!(
                "Download speed: {}/s",
                ByteSize(peer_state.bytes_recv as u64 / peer_state.timestamp_reset.elapsed().as_secs()),
            ),
        ).unwrap();
        peer_state.bytes_recv = 0;
        peer_state.timestamp_reset = Instant::now();
    }

    // If piece done
    let piece_len = if peer_state.piece_index == torrent.piece_hashes.len() - 1 {
        let total_len = match &torrent.content {
            FileType::SingleFile(len) => *len,
            FileType::MultiFile(files) => files.iter().map(|file| file.length).sum(),
        };
        let rem = total_len % torrent.piece_length;
        if rem == 0 { torrent.piece_length } else { rem }
    } else {
        torrent.piece_length
    };

    if peer_state.piece_buf.len() == piece_len {
        let piece_hash: [u8; 20] = Sha1::digest(&peer_state.piece_buf).into();
        if piece_hash != torrent.piece_hashes[peer_state.piece_index - 1] { return Err("Piece hashes don't match".to_string()); }

        std::fs::write(format!("pieces/{}.piece", peer_state.piece_index), &peer_state.piece_buf).unwrap();

        if peer_state.piece_index == torrent.piece_hashes.len() { return Err("Content done".to_string()); }
        peer_state.piece_buf = Vec::with_capacity(torrent.piece_length);
    }

    Ok(())
}

async fn next_block(torrent: &Torrent, peer_state: &mut PeerState, stream: &mut TcpStream) {
    let length = (torrent.piece_length - (peer_state.block_index * 16384)).min(16384);

    // TODO experiment with max request size
    let mut req: Vec<u8> = Vec::new();
    req.extend_from_slice(&13u32.to_be_bytes());                                    // msg_length
    req.extend_from_slice(&6u8.to_be_bytes());                                      // msg_type - request
    req.extend_from_slice(&(peer_state.piece_index as u32).to_be_bytes());          // piece index
    req.extend_from_slice(&(peer_state.block_index as u32 * 16384).to_be_bytes());  // begin
    req.extend_from_slice(&(length as u32).to_be_bytes());                          // length
    stream.write_all(&req).await.unwrap();
    println!("Sent request: {}, {}", peer_state.piece_index, peer_state.block_index);

    let total_blocks = (torrent.piece_length as f64 / 16384.0).ceil() as usize;

    if peer_state.block_index + 1 == total_blocks {
        peer_state.piece_index += 1;
        peer_state.block_index = 0;
    } else {
        peer_state.block_index += 1;
    }
}

