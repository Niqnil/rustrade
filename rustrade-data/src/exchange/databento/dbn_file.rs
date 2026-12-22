//! Reads the records of a local DBN file, telling a file that ends early from a complete one.

use super::error::{cut_short_error, file_error};
use crate::error::DataError;
use databento::dbn::{
    self, HasRType, RecordHeader, VersionUpgradePolicy,
    decode::{
        DynReader,
        dbn::fsm::{DbnFsm, ProcessResult},
    },
};
use std::{
    fs::File,
    io::{self, BufReader, Read},
    path::Path,
};

/// The records of a `.dbn` or `.dbn.zst` file.
///
/// `dbn`'s own file decoder takes the end of the input for the end of the data, even part way
/// through a record or a compressed frame. This drives the same state machine, and checks at the
/// end of the input that nothing is left over.
pub(super) struct DbnFile {
    reader: DynReader<'static, BufReader<File>>,
    fsm: DbnFsm,
    /// Set by the end of the file and by an error, after which there are no more records.
    ended: bool,
}

impl DbnFile {
    /// Opens the file at `path` and reads its header.
    pub(super) fn open(path: &Path) -> Result<Self, DataError> {
        const CONTEXT: &str = "opening DBN file";
        let reader = DynReader::from_file(path).map_err(|e| file_error(CONTEXT, e))?;
        let fsm = DbnFsm::builder()
            .upgrade_policy(VersionUpgradePolicy::AsIs)
            .build()
            .map_err(|e| file_error(CONTEXT, e))?;
        let mut file = Self {
            reader,
            fsm,
            ended: false,
        };
        loop {
            match file.fsm.process() {
                ProcessResult::Metadata(_) => return Ok(file),
                ProcessResult::ReadMore(_) => {
                    if !file.read_more(CONTEXT)? {
                        return Err(cut_short_error(CONTEXT, "its header"));
                    }
                }
                ProcessResult::Record(()) => {
                    unreachable!("the state machine decodes the header before any record")
                }
                ProcessResult::Err(e) => return Err(file_error(CONTEXT, e)),
            }
        }
    }

    /// The next record, or `None` at the end of the file. An error is the last item: only `None`
    /// follows it.
    ///
    /// # Errors
    /// If the file cannot be read, ends part way through a record or a compressed frame, or holds
    /// a record that is damaged or not a `T`.
    pub(super) fn next_record<T: HasRType<Header = RecordHeader>>(
        &mut self,
    ) -> Result<Option<&T>, DataError> {
        const CONTEXT: &str = "decoding DBN record";
        if self.ended {
            return Ok(None);
        }
        // Cleared again below once there is a record to give.
        self.ended = true;
        while !self.fsm.has_buffered_record() {
            match self.fsm.process_batch() {
                ProcessResult::Record(_) => {}
                ProcessResult::ReadMore(_) => {
                    if !self.read_more(CONTEXT)? {
                        return if self.fsm.data().is_empty() {
                            Ok(None)
                        } else {
                            Err(cut_short_error(CONTEXT, "a record"))
                        };
                    }
                }
                ProcessResult::Metadata(_) => {
                    unreachable!("the header was decoded when the file was opened")
                }
                ProcessResult::Err(e) => return Err(file_error(CONTEXT, e)),
            }
        }
        let Some(record) = self.fsm.next_buffered_record() else {
            return Ok(None);
        };
        let record = record.try_get().map_err(|e| file_error(CONTEXT, e))?;
        self.ended = false;
        Ok(Some(record))
    }

    /// Reads more of the file into the state machine. Returns whether there was any more.
    fn read_more(&mut self, context: &'static str) -> Result<bool, DataError> {
        loop {
            match self.reader.read(self.fsm.space()) {
                Ok(0) => return Ok(false),
                Ok(read) => {
                    self.fsm.fill(read);
                    return Ok(true);
                }
                Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
                // Only the decompressor gives this: a plain file ends with `Ok(0)`.
                Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => {
                    return Err(cut_short_error(context, "a compressed frame"));
                }
                Err(e) => return Err(file_error(context, dbn::Error::io(e, "reading"))),
            }
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)] // Test code: panics on bad input are acceptable
mod tests {
    use super::*;
    use crate::exchange::databento::DatabentoErrorKind;
    use databento::dbn::{
        Metadata, OhlcvMsg, SType, Schema, TradeMsg,
        encode::{DbnEncoder, EncodeRecord},
        enums::rtype,
    };

    const RECORDS: usize = 3;

    fn metadata() -> Metadata {
        Metadata::builder()
            .dataset("GLBX.MDP3")
            .schema(Some(Schema::Trades))
            .start(0)
            .stype_in(Some(SType::RawSymbol))
            .stype_out(SType::InstrumentId)
            .build()
    }

    fn encode<W: io::Write>(mut encoder: DbnEncoder<W>) {
        for sequence in 0..RECORDS {
            let trade = TradeMsg {
                hd: RecordHeader::new::<TradeMsg>(rtype::MBP_0, 1, 42, 1_000),
                sequence: u32::try_from(sequence).unwrap(),
                ..Default::default()
            };
            encoder.encode_record(&trade).unwrap();
        }
    }

    fn plain() -> Vec<u8> {
        let mut bytes = Vec::new();
        encode(DbnEncoder::new(&mut bytes, &metadata()).unwrap());
        bytes
    }

    fn compressed() -> Vec<u8> {
        let mut bytes = Vec::new();
        encode(DbnEncoder::with_zstd(&mut bytes, &metadata()).unwrap());
        bytes
    }

    /// How many trades a file holding `contents` gives, and the error it ends with, if any.
    fn read<T: HasRType<Header = RecordHeader>>(contents: &[u8]) -> (usize, Option<DataError>) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("trades.dbn");
        std::fs::write(&path, contents).unwrap();
        let mut file = match DbnFile::open(&path) {
            Ok(file) => file,
            Err(error) => return (0, Some(error)),
        };
        let mut count = 0;
        loop {
            match file.next_record::<T>() {
                Ok(Some(_)) => count += 1,
                Ok(None) => return (count, None),
                Err(error) => {
                    assert!(matches!(file.next_record::<T>(), Ok(None)), "went on");
                    return (count, Some(error));
                }
            }
        }
    }

    fn assert_cut_short(error: Option<DataError>, case: &str) {
        assert!(
            matches!(
                &error,
                Some(DataError::Databento { kind: DatabentoErrorKind::Decode, message, .. })
                    if message.contains("cut short") || message.contains("unable to determine")
            ),
            "{case}: {error:?}"
        );
    }

    #[test]
    fn a_plain_file_cut_anywhere_but_between_records_ends_with_an_error() {
        let whole = plain();
        let record = size_of::<TradeMsg>();
        let header = whole.len() - RECORDS * record;
        for length in 0..=whole.len() {
            let (count, error) = read::<TradeMsg>(&whole[..length]);
            let records = length.saturating_sub(header);
            assert_eq!(count, records / record, "{length} bytes");
            if length >= header && records.is_multiple_of(record) {
                assert_eq!(error, None, "{length} bytes");
            } else {
                assert_cut_short(error, &format!("{length} bytes"));
            }
        }
    }

    #[test]
    fn a_compressed_file_cut_anywhere_ends_with_an_error() {
        let whole = compressed();
        assert_eq!(read::<TradeMsg>(&whole), (RECORDS, None));
        for length in 0..whole.len() {
            let (_, error) = read::<TradeMsg>(&whole[..length]);
            assert_cut_short(error, &format!("{length} of {} bytes", whole.len()));
        }
    }

    #[test]
    fn a_record_of_another_type_ends_the_file() {
        let (count, error) = read::<OhlcvMsg>(&plain());
        assert_eq!(count, 0);
        assert!(
            matches!(
                error,
                Some(DataError::Databento {
                    kind: DatabentoErrorKind::Decode,
                    ..
                })
            ),
            "{error:?}"
        );
    }

    #[test]
    fn a_damaged_record_ends_the_file_after_those_before_it() {
        let mut bytes = plain();
        // A record whose length field, zero, is shorter than the header itself.
        let last = bytes.len() - size_of::<TradeMsg>();
        bytes[last..].fill(0);
        let (count, error) = read::<TradeMsg>(&bytes);
        assert_eq!(count, RECORDS - 1);
        assert!(
            matches!(
                error,
                Some(DataError::Databento {
                    kind: DatabentoErrorKind::Decode,
                    ..
                })
            ),
            "{error:?}"
        );
    }
}
