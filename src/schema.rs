use bytemuck::Pod;
/// Stable within a versioned schema. Share the defining crate between peers.
pub trait ShmData: Pod + Send + Sync {
    /// Identifier shared by peers; change it when the wire layout changes.
    const SCHEMA_ID: u64;
}
macro_rules! primitive {
    ($($t:ty => $id:expr),*) => { $(impl ShmData for $t { const SCHEMA_ID:u64=$id; })* }
}
primitive!(u8=>1,u16=>2,u32=>3,u64=>4,u128=>5,i8=>6,i16=>7,i32=>8,i64=>9,i128=>10,f32=>11,f64=>12);
impl<T: ShmData, const N: usize> ShmData for [T; N] {
    const SCHEMA_ID: u64 = __mix(
        __mix(0xcbf29ce484222325, &T::SCHEMA_ID.to_le_bytes()),
        &(N as u64).to_le_bytes(),
    ) & 0x3fff_ffff_ffff_ffff
        | (1u64 << 62);
}
#[doc(hidden)]
pub const fn __mix(mut h: u64, s: &[u8]) -> u64 {
    let mut i = 0;
    while i < s.len() {
        h = (h ^ (s[i] as u64)).wrapping_mul(0x100000001b3);
        i += 1;
    }
    h.wrapping_mul(0x100000001b3)
}
