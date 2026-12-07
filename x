pub struct Status {
    incomplete_pieces: Vec<(usize, Vec<u8>)>,
    done: Vec<u8>,
    working: Vec<u8>,
}

pub struct Peer {
    status: Arc<Mutex<Status>>,
    connection: Connection,
    have: Vec<u8>,

    piece_buf: Vec<u8>,
    piece_idx: usize,
    block_idx: usize,
}

impl Peer {
    pub fn new(connection: Connection) -> Arc<Self> {
        let peer = Arc::new(Peer { 
            ...
            block_idx: -1,
        });

        let peer_clone = Arc::clone(&peer);

        tokio::spawn(async move {
            if let Err(e) = peer_clone.listener().await {
                match e {
                    _ => panic!("{e}")
                };
            }
        });

        peer
    }

    pub fn handshake() {}

    async fn listener(&mut self, piece_idx: usize) -> Result<(), anyhow::Error> {
        loop {
            Choke => nothing,
            Unchoke => next_block,
            Have => update have,
            Bitfield => update have,
            Piece => {
                update piece_buf;

                if piece done {
                    verify piece;
                    write to disk;
                    Ok(())
                }

                next_block;
            }
        }
    }

    async fn next_block(&mut self) {
        if piece started { return; }
        if piece done { return; }
        send request;
    }
}

impl Peer {
    pub fn peer_download(&mut self) -> Result<(), anyhow::Error> {
        loop {

            // Download all incomplete pieces
            for incomplete_piece in incomplete_pieces. {
                if have piece { 
                    (piece_idx, piece_buf) = incomplete_piece;
                    download_piece(piece_idx);
                }
            }

            // Get next piece
            let next_piece = done.iter().zip(working.iter()).zip(have.iter()).enumerate.find_map(|(byte_idx, (d_byte, w_byte, h_byte))| {
                (0..8).position(|bit_idx| {
                    let d_bit = (d_byte & (1 << (7 - bit_idx))) >> (7 - bit_idx);
                    let w_bit = (w_byte & (1 << (7 - bit_idx))) >> (7 - bit_idx);
                    let h_bit = (w_byte & (1 << (7 - bit_idx))) >> (7 - bit_idx);

                    if d_bit == 0 && w_bit == 0 && h_bit == 1 {
                        working[byte_idx] |= 1 << bit_idx;
                        return true;
                    }
                }).map(|bit_idx| {
                    byte_idx * 8 + bit_idx
                })
            });
            
            // Download next piece
            match next_piece {
                Some(next_piece) => {
                    self.block_idx = 0;
                    self.piece_idx = next_piece;
                    self.next_block().await;
                }
                None => Ok(())    // Content done
            }
        }
    }
}

