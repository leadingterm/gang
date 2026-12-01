//! Encoding of S3 content-defined chunk manifests.

use gang_cas::MAX_CHUNK_SIZE;
use gang_types::Digest;

pub(crate) const FORMAT: &str = "chunked-v1";
pub(crate) const MAX_MANIFEST: usize = 4 * 1024 * 1024;
const MAGIC: &[u8; 8] = b"GANGCHK1";
const HEADER: usize = 20;
const ENTRY: usize = 36;

pub(crate) fn encode(total: u64, chunks: &[Digest]) -> Option<Vec<u8>> {
    let size = HEADER.checked_add(chunks.len().checked_mul(ENTRY)?)?;
    if size > MAX_MANIFEST {
        return None;
    }
    let count = u32::try_from(chunks.len()).ok()?;
    let mut out = Vec::with_capacity(size);
    out.extend_from_slice(MAGIC);
    out.extend_from_slice(&total.to_be_bytes());
    out.extend_from_slice(&count.to_be_bytes());
    for chunk in chunks {
        out.extend_from_slice(chunk.hash());
        out.extend_from_slice(&u32::try_from(chunk.size()).ok()?.to_be_bytes());
    }
    Some(out)
}

pub(crate) fn decode(bytes: &[u8], requested: Digest) -> Option<Vec<Digest>> {
    if bytes.len() < HEADER || bytes.len() > MAX_MANIFEST || &bytes[..8] != MAGIC {
        return None;
    }
    let total = u64::from_be_bytes(bytes[8..16].try_into().ok()?);
    let count = usize::try_from(u32::from_be_bytes(bytes[16..20].try_into().ok()?)).ok()?;
    if total != requested.size()
        || count == 0
        || HEADER.checked_add(count.checked_mul(ENTRY)?)? != bytes.len()
    {
        return None;
    }
    let mut chunks = Vec::with_capacity(count);
    let mut sum = 0_u64;
    for entry in bytes[HEADER..].chunks_exact(ENTRY) {
        let hash = entry[..32].try_into().ok()?;
        let len = u32::from_be_bytes(entry[32..].try_into().ok()?);
        if len == 0 || u64::from(len) > u64::try_from(MAX_CHUNK_SIZE).ok()? {
            return None;
        }
        sum = sum.checked_add(u64::from(len))?;
        chunks.push(Digest::new(hash, u64::from(len)));
    }
    (sum == total).then_some(chunks)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn manifest_rejects_malformed_input() {
        let pieces = [Digest::from_bytes(b"abc"), Digest::from_bytes(b"de")];
        let digest = Digest::from_bytes(b"abcde");
        let data = encode(digest.size(), &pieces).unwrap();
        assert_eq!(decode(&data, digest), Some(pieces.to_vec()));
        for index in [0, 15, 19, 55] {
            let mut bad = data.clone();
            bad[index] ^= 0xff;
            assert!(decode(&bad, digest).is_none());
        }
        let mut zero = data.clone();
        zero[52..56].copy_from_slice(&0_u32.to_be_bytes());
        assert!(decode(&zero, digest).is_none());
        let mut too_large = data.clone();
        too_large[52..56].copy_from_slice(&u32::MAX.to_be_bytes());
        assert!(decode(&too_large, digest).is_none());
        assert!(decode(&data[..data.len() - 1], digest).is_none());
        let mut trailing = data;
        trailing.push(0);
        assert!(decode(&trailing, digest).is_none());
    }
}
