//! WriteBatch: a group of puts and deletes committed atomically with one fsync.
//!
//! On disk a batch is ONE WAL frame with ONE checksum, so recovery sees either
//! the whole batch or none of it.
//!
//! WAL frame formats (both start with the same 8 byte header):
//!
//! Legacy single record (written by `Record::encode`, unchanged):
//!   [crc u32][len u32][seq u64][kind u8][key_len u32][key][val_len u32][val]
//!
//! Batch frame:
//!   [crc u32][len u32 | BATCH_FLAG][first_seq u64][count u32]
//!     then `count` times: [kind u8][key_len u32][key][val_len u32][val]
//!
//! `len` is the payload length. Legacy records are capped at 64 MiB, so the top
//! bit of their length word is always 0; a set top bit marks a batch frame.
//! The crc covers the whole payload. Operation i gets sequence first_seq + i.

use crate::encode::crc32;
use crate::error::{Error, Result};
use crate::record::{Kind, Record};
use std::io::{Cursor, Read};

/// Top bit of the length word: set for batch frames, never set by legacy records.
pub(crate) const BATCH_FLAG: u32 = 0x8000_0000;

/// Same cap as a legacy record. A length above this is treated as a torn tail
/// by the reader, so the writer must never produce one.
pub(crate) const MAX_FRAME_LEN: usize = 64 * 1024 * 1024;

const HEADER_LEN: usize = 8; // crc u32 + len u32
const BATCH_PREFIX_LEN: usize = 12; // first_seq u64 + count u32
const OP_OVERHEAD: usize = 9; // kind u8 + key_len u32 + val_len u32

#[derive(Debug, Clone, PartialEq, Eq)]
struct BatchOp {
    kind: Kind,
    key: Vec<u8>,
    value: Vec<u8>, // empty for deletes
}

/// An ordered list of puts and deletes, applied atomically by `Db::write_batch`.
/// Within a batch, a later operation on the same key wins.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct WriteBatch {
    ops: Vec<BatchOp>,
}

impl WriteBatch {
    pub fn new() -> WriteBatch {
        WriteBatch::default()
    }

    pub fn put(&mut self, key: &[u8], value: &[u8]) -> &mut WriteBatch {
        self.ops.push(BatchOp {
            kind: Kind::Put,
            key: key.to_vec(),
            value: value.to_vec(),
        });
        self
    }

    pub fn delete(&mut self, key: &[u8]) -> &mut WriteBatch {
        self.ops.push(BatchOp {
            kind: Kind::Tombstone,
            key: key.to_vec(),
            value: Vec::new(),
        });
        self
    }

    pub fn len(&self) -> usize {
        self.ops.len()
    }

    pub fn is_empty(&self) -> bool {
        self.ops.is_empty()
    }

    pub fn clear(&mut self) {
        self.ops.clear();
    }

    /// Encoded payload size in bytes (used for size checks and group caps).
    pub(crate) fn payload_len(&self) -> usize {
        BATCH_PREFIX_LEN
            + self
                .ops
                .iter()
                .map(|op| OP_OVERHEAD + op.key.len() + op.value.len())
                .sum::<usize>()
    }

    /// Encode the batch as one checksummed WAL frame, numbering operations
    /// from `first_seq`. Fails (before any byte is written) if the frame
    /// would exceed MAX_FRAME_LEN, because recovery could not read it back.
    pub(crate) fn encode_frame(&self, first_seq: u64) -> Result<Vec<u8>> {
        self.check_size()?;
        let payload_len = self.payload_len();

        let mut payload = Vec::with_capacity(payload_len);
        payload.extend_from_slice(&first_seq.to_le_bytes());
        payload.extend_from_slice(&(self.ops.len() as u32).to_le_bytes());
        for op in &self.ops {
            payload.push(op.kind.to_byte());
            payload.extend_from_slice(&(op.key.len() as u32).to_le_bytes());
            payload.extend_from_slice(&op.key);
            payload.extend_from_slice(&(op.value.len() as u32).to_le_bytes());
            payload.extend_from_slice(&op.value);
        }
        debug_assert_eq!(payload.len(), payload_len);

        let mut frame = Vec::with_capacity(HEADER_LEN + payload.len());
        frame.extend_from_slice(&crc32(&payload).to_le_bytes());
        frame.extend_from_slice(&(payload.len() as u32 | BATCH_FLAG).to_le_bytes());
        frame.extend_from_slice(&payload);
        Ok(frame)
    }

    /// Fail if the batch is too large to be written as one WAL frame.
    pub(crate) fn check_size(&self) -> Result<()> {
        let payload_len = self.payload_len();
        if payload_len > MAX_FRAME_LEN {
            return Err(Error::Io(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                format!("write batch too large: {payload_len} bytes (max {MAX_FRAME_LEN})"),
            )));
        }
        Ok(())
    }

    /// Turn the batch into records with contiguous sequence numbers.
    pub(crate) fn into_records(self, first_seq: u64) -> impl Iterator<Item = Record> {
        self.ops.into_iter().enumerate().map(move |(i, op)| Record {
            seq: first_seq + i as u64,
            kind: op.kind,
            key: op.key,
            value: op.value,
        })
    }
}

/// Read the next WAL entry, in either format.
///   Ok(Some(records)) -> one complete, checksum-valid entry (1 record for a
///                        legacy frame, all of a batch's records for a batch)
///   Ok(None)          -> clean EOF or a torn trailing entry
///   Err(Corruption)   -> a fully read entry whose checksum does not match
///
/// A batch's records are returned only after its whole frame has been read and
/// its checksum verified, which is what makes a batch atomic on recovery.
pub(crate) fn read_wal_entry<R: Read>(r: &mut R) -> Result<Option<Vec<Record>>> {
    let mut header = [0u8; HEADER_LEN];
    if !read_full_or_none(r, &mut header)? {
        return Ok(None);
    }
    let crc_expected = u32::from_le_bytes(header[0..4].try_into().unwrap());
    let len_word = u32::from_le_bytes(header[4..8].try_into().unwrap());
    let is_batch = len_word & BATCH_FLAG != 0;
    let len = (len_word & !BATCH_FLAG) as usize;

    if len > MAX_FRAME_LEN {
        return Ok(None); // garbage length: same handling as a torn legacy record
    }
    let mut payload = vec![0u8; len];
    if !read_full_or_none(r, &mut payload)? {
        return Ok(None); // torn payload
    }

    if !is_batch {
        // Legacy record: hand the exact bytes to the existing decoder so the
        // old format is parsed by the same code that has always parsed it.
        let mut bytes = Vec::with_capacity(HEADER_LEN + len);
        bytes.extend_from_slice(&header);
        bytes.extend_from_slice(&payload);
        return Ok(Record::decode(&mut Cursor::new(bytes))?.map(|rec| vec![rec]));
    }

    let crc_actual = crc32(&payload);
    if crc_actual != crc_expected {
        return Err(Error::Corruption(format!(
            "batch crc mismatch: expected {crc_expected:#010x}, got {crc_actual:#010x}"
        )));
    }
    decode_batch_payload(&payload).map(Some)
}

/// Parse a checksum-verified batch payload. Bounds are still checked so a
/// malformed frame is reported as corruption instead of panicking.
fn decode_batch_payload(payload: &[u8]) -> Result<Vec<Record>> {
    let mut p = Parser {
        buf: payload,
        off: 0,
    };
    let first_seq = u64::from_le_bytes(p.take(8)?.try_into().unwrap());
    let count = u32::from_le_bytes(p.take(4)?.try_into().unwrap()) as usize;

    let mut records = Vec::with_capacity(count.min(payload.len() / OP_OVERHEAD));
    for i in 0..count {
        let kind = Kind::from_byte(p.take(1)?[0])?;
        let key_len = u32::from_le_bytes(p.take(4)?.try_into().unwrap()) as usize;
        let key = p.take(key_len)?.to_vec();
        let val_len = u32::from_le_bytes(p.take(4)?.try_into().unwrap()) as usize;
        let value = p.take(val_len)?.to_vec();
        records.push(Record {
            seq: first_seq + i as u64,
            kind,
            key,
            value,
        });
    }
    if p.off != payload.len() {
        return Err(Error::Corruption("trailing bytes in batch frame".into()));
    }
    Ok(records)
}

struct Parser<'a> {
    buf: &'a [u8],
    off: usize,
}

impl<'a> Parser<'a> {
    fn take(&mut self, n: usize) -> Result<&'a [u8]> {
        let end = self.off.checked_add(n).filter(|&e| e <= self.buf.len());
        match end {
            Some(end) => {
                let s = &self.buf[self.off..end];
                self.off = end;
                Ok(s)
            }
            None => Err(Error::Corruption("batch frame field out of bounds".into())),
        }
    }
}

/// Fill `buf` completely; false on EOF before it is full (a torn tail).
fn read_full_or_none<R: Read>(r: &mut R, buf: &mut [u8]) -> Result<bool> {
    let mut filled = 0;
    while filled < buf.len() {
        let n = r.read(&mut buf[filled..])?;
        if n == 0 {
            return Ok(false);
        }
        filled += n;
    }
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample() -> WriteBatch {
        let mut b = WriteBatch::new();
        b.put(b"a", b"1").delete(b"b").put(b"a", b"2");
        b
    }

    fn read_all(bytes: Vec<u8>) -> Result<Vec<Record>> {
        let mut cur = Cursor::new(bytes);
        let mut out = Vec::new();
        while let Some(recs) = read_wal_entry(&mut cur)? {
            out.extend(recs);
        }
        Ok(out)
    }

    #[test]
    fn batch_frame_round_trip_assigns_contiguous_seqs() {
        let frame = sample().encode_frame(10).unwrap();
        let recs = read_all(frame).unwrap();
        let expected: Vec<Record> = sample().into_records(10).collect();
        assert_eq!(recs, expected);
        assert_eq!(
            recs.iter().map(|r| r.seq).collect::<Vec<_>>(),
            vec![10, 11, 12]
        );
    }

    #[test]
    fn legacy_and_batch_frames_interleave() {
        let legacy = Record {
            seq: 1,
            kind: Kind::Put,
            key: b"x".to_vec(),
            value: b"y".to_vec(),
        };
        let mut bytes = legacy.encode();
        bytes.extend(sample().encode_frame(2).unwrap());
        bytes.extend(legacy.encode());
        let recs = read_all(bytes).unwrap();
        assert_eq!(recs.len(), 5);
        assert_eq!(recs[0], legacy);
        assert_eq!(recs[3].seq, 4);
        assert_eq!(recs[4], legacy);
    }

    #[test]
    fn torn_batch_frame_yields_nothing_at_every_cut() {
        let frame = sample().encode_frame(1).unwrap();
        for cut in 0..frame.len() {
            let recs = read_all(frame[..cut].to_vec()).unwrap();
            assert!(
                recs.is_empty(),
                "cut at {cut} leaked {} records",
                recs.len()
            );
        }
    }

    #[test]
    fn corrupt_batch_payload_is_detected() {
        let mut frame = sample().encode_frame(1).unwrap();
        let last = frame.len() - 1;
        frame[last] ^= 0xFF;
        assert!(matches!(read_all(frame), Err(Error::Corruption(_))));
    }

    #[test]
    fn oversized_batch_is_rejected_before_writing() {
        let mut b = WriteBatch::new();
        b.put(b"k", &vec![0u8; MAX_FRAME_LEN]);
        assert!(b.encode_frame(1).is_err());
    }
}
