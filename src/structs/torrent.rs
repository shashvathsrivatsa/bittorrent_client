use crate::*;

// ——— Torrent ————————————————————————————————————————————————————————————————————————————————————————————————————————

#[derive(Debug, Clone)]
pub struct Torrent {
    pub announce: SocketAddr,
    pub announce_list: Vec<Vec<SocketAddr>>,
    pub creation_date: u64,

    pub content: FileType,
    pub name: String,
    pub piece_length: usize,
    pub piece_hashes: Vec<[u8; 20]>,
}

#[derive(Debug, Clone)]
pub enum FileType {
    SingleFile(usize),
    MultiFile(Vec<TorrentFile>)
}

#[derive(Debug, Clone)]
pub struct TorrentFile {
    pub length: usize,
    pub path: Vec<String>,
}

impl Torrent {
    pub fn from_bencode_value(root: &BencodeValue) -> Self {
        let BencodeValue::Dict(torrent) = root else { panic!(); };

        // TODO: later implement HTTP
        let parse_udp = |url: String| -> Option<SocketAddr> {
            let host = url.split('/').nth(2).unwrap();
            match host.to_socket_addrs() {
                Ok(mut ip) => ip.next(),
                Err(_) => {
                    eprintln!("DNS failed - {}", host);
                    None
                },
            }
        };

        // Announce
        let BencodeValue::Bytes(announce) = torrent.get("announce".as_bytes()).unwrap() else { panic!(); };
        let announce = parse_udp(String::from_utf8(announce.clone()).unwrap()).unwrap();

        // Anounce list
        let BencodeValue::List(announce_list) = torrent.get("announce-list".as_bytes()).unwrap() else { panic!(); };
        let announce_list: Vec<Vec<SocketAddr>> = announce_list.into_iter().map(|item| {
            let BencodeValue::List(item) = item else { panic!(); };

            let item: Vec<SocketAddr> = item.into_iter().map(|url| {
                let BencodeValue::Bytes(url) = url.clone() else { panic!(); };
                parse_udp(String::from_utf8(url).unwrap())
            }).flatten().collect();

            item
        }).collect();

        // Creation date
        let BencodeValue::Int(creation_date) = torrent.get("creation date".as_bytes()).unwrap() else { panic!(); };
        let creation_date = *creation_date as u64;

        // Content
        let BencodeValue::Dict(info) = torrent.get("info".as_bytes()).unwrap() else { panic!(); };

        let content = match info.get("files".as_bytes()) {
            Some(files) => {
                let BencodeValue::List(files) = files else { panic!(); };

                let files: Vec<TorrentFile> = files.into_iter().map(|file| {
                    let BencodeValue::Dict(file) = file else { panic!(); };

                    let BencodeValue::Int(length) = file.get("length".as_bytes()).unwrap() else { panic!(); };
                    let length = *length as usize;

                    let BencodeValue::List(path) = file.get("path".as_bytes()).unwrap() else { panic!(); };

                    let path: Vec<String> = path.into_iter().map(|sub_path| {
                        let BencodeValue::Bytes(sub_path) = sub_path else { panic!(); };
                        String::from_utf8(sub_path.clone()).unwrap()
                    }).collect();

                    TorrentFile { length, path }
                }).collect();

                FileType::MultiFile(files)
            },
            None => {
                let BencodeValue::Int(length) = info.get("length".as_bytes()).unwrap() else { panic!(); };
                let length = *length as usize;
                FileType::SingleFile(length)
            }
        };

        // Name
        let BencodeValue::Bytes(name) = info.get("name".as_bytes()).unwrap() else { panic!(); };
        let name = String::from_utf8(name.clone()).unwrap();

        // Piece length
        let BencodeValue::Int(piece_length) = info.get("piece length".as_bytes()).unwrap() else { panic!(); };
        let piece_length = *piece_length as usize;

        // Pieces
        let BencodeValue::Bytes(piece_hashes) = info.get("pieces".as_bytes()).unwrap() else { panic!(); };
        let piece_hashes: Vec<[u8; 20]> = piece_hashes.chunks(20).map(|chunk| chunk.try_into().unwrap()).collect();

        // Return
        Self { announce, announce_list, creation_date, content, name, piece_length, piece_hashes }
    }
}

