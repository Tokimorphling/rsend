use std::time::Duration;

use bytes::Bytes;
use rsend_core::relay::{ChunkStore, RoomId, RoomManifest};
use rsend_core::types::{TransferId, TransferItemKind};
use rsend_services::relay::{MemoryChunkStore, RelayReceiver, RelaySender, RelayTransferOpts};
use tokio::time::timeout;

#[tokio::test]
async fn memory_store_overlaps_put_get() {
    let store = MemoryChunkStore::new();
    let room = RoomId::from_code("room-overlap");

    let s = store.clone();
    let room_s = room.clone();
    let producer = tokio::spawn(async move {
        let manifest = RoomManifest {
            room: room_s.clone(),
            transfer_id: TransferId::new(),
            kind: TransferItemKind::File,
            name: "x.bin".into(),
            total_bytes: Some(3),
            chunk_size: 1,
            total_chunks: None,
            sealed: false,
            auth_token: None,
        };
        s.put_manifest(&manifest).await.unwrap();
        for (i, b) in [b'a', b'b', b'c'].into_iter().enumerate() {
            tokio::time::sleep(Duration::from_millis(30)).await;
            s.put_chunk(&room_s, i as u64, Bytes::from(vec![b]))
                .await
                .unwrap();
        }
        s.seal(&room_s, 3).await.unwrap();
    });

    let consumer = tokio::spawn(async move {
        let rx = RelayReceiver {
            store: &store,
            progress: None,
        };
        let (_m, data) = timeout(Duration::from_secs(5), rx.recv_all(&room))
            .await
            .expect("timeout")
            .unwrap();
        assert_eq!(data, b"abc");
    });

    producer.await.unwrap();
    consumer.await.unwrap();
}

#[tokio::test]
async fn sender_helper_file_bytes() {
    let store = MemoryChunkStore::new();
    let room = RoomId::from_code("room-bytes");
    let store_s = store.clone();
    let room2 = room.clone();
    let send = tokio::spawn(async move {
        let sender = RelaySender {
            store: &store_s,
            opts: RelayTransferOpts {
                chunk_size: 2,
                auth_token: None,
            },
            progress: None,
        };
        sender
            .send_bytes(room2, "t.txt", TransferItemKind::Text, b"hello-world")
            .await
            .unwrap()
    });
    let rx = RelayReceiver {
        store: &store,
        progress: None,
    };
    let (_m, data) = rx.recv_all(&room).await.unwrap();
    send.await.unwrap();
    assert_eq!(data, b"hello-world");
}
