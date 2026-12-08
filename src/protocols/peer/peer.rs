use crate::*;

// ——— Peer ———————————————————————————————————————————————————————————————————————————————————————————————————————————

pub struct Status {
    pub incomplete_pieces: Vec<(Vec<u8>, usize, usize)>,
    pub done: Bitfield,
    pub working: Bitfield,
}

impl Status {
    pub fn new(piece_count: usize) -> Self {
        let bytes = (piece_count as f64 / 8.0).ceil() as usize;
        Status {
            incomplete_pieces: vec![],
            done: Bitfield { bitfield: vec![0u8; bytes] },
            working: Bitfield { bitfield: vec![0u8; bytes] },
        }
    }
}

pub struct Peer {
    pub peer_id: String,

    pub status: Arc<Mutex<Status>>,
    pub writer: Arc<Mutex<OwnedWriteHalf>>,
    pub torrent: Torrent,
    pub have: Bitfield,

    pub piece_buf: Vec<u8>,
    pub piece_idx: usize,
    pub block_idx: usize,

    pub peer_ready: Arc<Notify>,
    pub piece_done: Arc<Notify>,

    pub pipeline: usize,
    pub log: File,
}

impl Peer {
    pub fn new(status: Arc<Mutex<Status>>, connection: Connection, torrent: Torrent) -> Arc<Mutex<Self>> {
        let piece_buf = Vec::with_capacity(torrent.piece_length);
        let bytes = (torrent.piece_hashes.len() as f64 / 8.0).ceil() as usize;
        let have = Bitfield { bitfield: vec![0u8; bytes] };

        let log = File::create(format!("logs/{}.log", connection.ip)).unwrap();
        writeln!(&log, "{}", connection.ip).unwrap();
        writeln!(&log, "{}", connection.ip.geolocate()).unwrap();

        let peer = Arc::new(Mutex::new(Peer { 
            peer_id: connection.ip.to_string(),
            status,
            writer: Arc::clone(&connection.writer),
            torrent,
            have,
            piece_buf,
            piece_idx: usize::MAX,
            block_idx: usize::MAX,
            peer_ready: Arc::new(Notify::new()),
            piece_done: Arc::new(Notify::new()),
            pipeline: 1,
            log,
        }));

        let peer_clone = Arc::clone(&peer);

        tokio::spawn(async move {
            if let Err(e) = listener(connection, &peer_clone).await {
                match e.to_string().as_str() {
                    "deadline has elapsed" | "Connection closed" => {
                        let peer = peer_clone.lock().await;
                        let mut status = peer.status.lock().await;

                        if peer.piece_buf.len() == 0 {
                            if peer.piece_idx != usize::MAX { status.working.zero(peer.piece_idx); }
                            writeln!(&peer.log, "Peer dropped (useless)").unwrap();
                            std::fs::rename(
                                format!("logs/{}.log", peer.peer_id),
                                format!("logs/dropped-useless/{}.log", peer.peer_id),
                            ).unwrap();

                        } else {
                            status.incomplete_pieces.push((peer.piece_buf.clone(), peer.piece_idx, peer.block_idx));
                            writeln!(&peer.log, "Peer dropped").unwrap();
                            std::fs::rename(
                                format!("logs/{}.log", peer.peer_id),
                                format!("logs/dropped/{}.log", peer.peer_id),
                            ).unwrap();

                        }

                        return;
                    },
                    _ => panic!("{e}")
                };
            }
        });

        peer
    }

    pub fn piece_len(&self) -> usize {
        if self.piece_idx == self.torrent.piece_hashes.len() - 1 {
            let total_len = match &self.torrent.content {
                FileType::SingleFile(len) => *len,
                FileType::MultiFile(files) => files.iter().map(|file| file.length).sum(),
            };
            let rem = total_len % self.torrent.piece_length;
            if rem == 0 { self.torrent.piece_length } else { rem }
        } else {
            self.torrent.piece_length
        }
    }
}

pub async fn peer_handshake(peer: SocketAddr, info_hash: &[u8], peer_id: &[u8]) -> Result<Connection, anyhow::Error> {
    let mut stream = timeout(Duration::from_secs(5), TcpStream::connect(peer)).await??;

    // Send
    let mut req: Vec<u8> = Vec::new();
    req.extend_from_slice(&19u8.to_be_bytes());               // length prefix
    req.extend_from_slice("BitTorrent protocol".as_bytes());  // protocol
    req.extend_from_slice(&0u64.to_be_bytes());               // buffer
    req.extend_from_slice(info_hash);                         // info_hash
    req.extend_from_slice(peer_id);                           // peer_id
    stream.write_all(&req).await?;

    // Receive
    let mut connection = Connection::new(peer, stream);
    connection.read(68).await?;
    let info_hash_recv: &[u8] = &connection.buffer[28..48];
    if info_hash_recv != info_hash { return Err(anyhow!("Malformed peer handshake response")); }

    connection.clean_buf(68);
    Ok(connection)
}
