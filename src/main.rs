use bittorrent::*;

// ——— Main ———————————————————————————————————————————————————————————————————————————————————————————————————————————

#[tokio::main]
async fn main() {

    // Metadata
    let data: Vec<u8> = std::fs::read("torrents/elden-ring.torrent").unwrap();

    let parsed = parse(&data, &mut 0);
    let json: serde_json::Value = serde_json::from_str(&format!("{parsed}")).unwrap();
    std::fs::write("torrent.json", serde_json::to_string_pretty(&json).unwrap()).unwrap();

    let torrent = Torrent::from_bencode_value(&parsed);
    println!("Total pieces: {}", torrent.piece_hashes.len());

    let info_hash: [u8; 20] = get_info_hash(&data);
    let peer_id: [u8; 20] = Sha1::digest("yoooo").into();

    // Hit trackers
    let peers = Arc::new(Mutex::new(Vec::<SocketAddr>::new()));

    let handles: Vec<_> = std::iter::once(torrent.announce)
        .chain(torrent.announce_list.iter().flatten().copied())
        .map(|tracker| {
            let peers = peers.clone();
            let torrent = torrent.clone();

            tokio::spawn(async move {
                match tracker_protocol(tracker, &torrent, &info_hash, &peer_id) {
                    Ok(peers_new) => {
                        let mut peers = peers.lock().await;
                        peers_new.into_iter().for_each(|peer| peers.push(peer));
                    },
                    Err(e) => match e.to_string().as_str() {
                        "Resource temporarily unavailable (os error 35)" => (),
                        _ => panic!("{}", e.to_string()),
                    }
                };
            })
        })
        .collect();

    futures::future::join_all(handles).await;

    let mut peers: Vec<SocketAddr> = peers.lock().await.clone();
    peers.sort();
    peers.dedup();
    println!("Peers: {}", peers.len());

    // Find connected peers
    std::fs::remove_dir_all("logs").ok();
    std::fs::create_dir_all("logs/dropped").unwrap();
    std::fs::create_dir_all("logs/dropped-useless").unwrap();

    let status = Arc::new(Mutex::new(Status::new(torrent.piece_hashes.len())));
    let connected_peers = Arc::new(Mutex::new(Vec::<_>::new()));

    let handles: Vec<_> = peers.into_iter().map(|peer| {
        let status = status.clone();
        let connected_peers = connected_peers.clone();
        let info_hash = info_hash.clone();
        let peer_id = peer_id.clone();
        let torrent = torrent.clone();

        tokio::spawn(async move {
            match peer_handshake(peer, &info_hash, &peer_id).await {
                Ok(connection) => {
                    let peer = Peer::new(status, connection, torrent);
                    connected_peers.lock().await.push(peer);
                },
                Err(_) => (),
            };
        })
    }).collect();

    futures::future::join_all(handles).await;

    let connected_peers: Vec<_> = connected_peers.lock().await.clone();
    println!("Connected peers: {}", connected_peers.len());
    println!("Downloading...");

    // Download pieces
    std::fs::remove_dir_all("pieces").ok();
    std::fs::create_dir_all("pieces").unwrap();

    let handles: Vec<_> = connected_peers.into_iter().map(|peer| {
        tokio::spawn(async move {
            match downloader(peer).await {
                Ok(_) => (),
                Err(e) => match e.to_string().as_str() {
                    "deadline has elapsed" => eprintln!("deadline has elapsed"),
                    "Connection closed" => {
                        panic!("Connection closed");
                    },
                    _ => panic!("{}", e.to_string()),
                }
            }
        })
    }).collect();

    futures::future::join_all(handles).await;

}

