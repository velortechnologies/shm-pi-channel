use bytemuck::{Pod, Zeroable};
use shm_pi_channel::{Mode, ShmData, channel, channel_async};
#[derive(Clone, Copy, Pod, Zeroable, ShmData, Debug, PartialEq)]
#[repr(C)]
struct SensorData {
    timestamp: u64,
    value: f64,
}
#[derive(Clone, Copy, Pod, Zeroable, ShmData)]
#[repr(C)]
struct Packet {
    payload: SensorData,
    source: [u8; 8],
}
#[test]
fn different_types() {
    let p = format!("/dev/shm/shm-pi-schema-{}", std::process::id());
    unsafe {
        let _ch = channel::bounded::<u64>(Mode::Main, &p, 2).unwrap();
        assert!(channel_async::bounded::<i64>(Mode::Connect, &p, 2).is_err());
        assert!(channel::bounded::<[u8; 8]>(Mode::Connect, &p, 2).is_err());
    }
    std::fs::remove_file(p).unwrap()
}
#[tokio::test]
async fn derived() {
    let p = format!("/dev/shm/shm-pi-derived-{}", std::process::id());
    let (tx, _) = unsafe { channel::bounded::<Packet>(Mode::Main, &p, 1).unwrap() };
    assert!(unsafe { channel_async::bounded::<[u64; 3]>(Mode::Connect, &p, 1) }.is_err());
    let (_, rx) = unsafe { channel_async::bounded::<Packet>(Mode::Connect, &p, 1).unwrap() };
    let payload = SensorData {
        timestamp: 123,
        value: 42.5,
    };
    tx.send(Packet {
        payload,
        source: [7; 8],
    })
    .unwrap();
    assert_eq!(rx.recv().await.unwrap().payload, payload);
    std::fs::remove_file(p).unwrap()
}
