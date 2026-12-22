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
    /// Set by the end of the file and by an error that stops the decoder: there are no more records.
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

    /// The next record, or `None` at the end of the file.
    ///
    /// # Errors
    /// If the file cannot be read, ends part way through a record or a compressed frame, or holds
    /// a damaged record: only `None` follows. Also if the record is not a `T`, after which the next
    /// call gives the record that follows it.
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
            unreachable!("the loop above ends only with a record buffered")
        };
        let decoded = record.try_get();
        // One of the right type is too short to hold a `T`: its length is damaged, so where the next
        // record starts is unknown.
        self.ended = decoded.is_err() && record.has::<T>();
        decoded.map(Some).map_err(|e| file_error(CONTEXT, e))
    }

    /// Reads more of the file into the state machine. Returns whether there was any more.
    fn read_more(&mut self, context: &'static str) -> Result<bool, DataError> {
        match read_uninterrupted(&mut self.reader, self.fsm.space()) {
            Ok(read) => {
                self.fsm.fill(read);
                Ok(read > 0)
            }
            // Only the decompressor gives this: a plain file ends with `Ok(0)`.
            Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => {
                Err(cut_short_error(context, "a compressed frame"))
            }
            Err(e) => Err(file_error(context, dbn::Error::io(e, "reading"))),
        }
    }
}

/// [`Read::read`], again if a signal interrupts it.
fn read_uninterrupted(reader: &mut impl Read, buffer: &mut [u8]) -> io::Result<usize> {
    loop {
        match reader.read(buffer) {
            Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
            result => return result,
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)] // Test code: panics on bad input are acceptable
mod tests {
    use super::*;
    use crate::exchange::databento::DatabentoErrorKind;
    use databento::dbn::{
        Compression, Metadata, OhlcvMsg, SType, Schema, TradeMsg,
        encode::{DbnEncoder, DynWriter, EncodeRecord},
        enums::rtype,
    };
    use std::io::Write;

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

    fn encode<W: io::Write>(mut encoder: DbnEncoder<W>, records: usize) {
        for sequence in 0..records {
            let trade = TradeMsg {
                hd: RecordHeader::new::<TradeMsg>(rtype::MBP_0, 1, 42, 1_000),
                sequence: u32::try_from(sequence).unwrap(),
                ..Default::default()
            };
            encoder.encode_record(&trade).unwrap();
        }
    }

    fn plain(records: usize) -> Vec<u8> {
        let mut bytes = Vec::new();
        encode(DbnEncoder::new(&mut bytes, &metadata()).unwrap(), records);
        bytes
    }

    /// `contents` as one compressed frame.
    fn frame(contents: &[u8]) -> Vec<u8> {
        let mut bytes = Vec::new();
        let mut writer = DynWriter::new(&mut bytes, Compression::Zstd).unwrap();
        writer.write_all(contents).unwrap();
        writer.finish().unwrap();
        drop(writer);
        bytes
    }

    /// How many records of type `T` a file holding `contents` gives, and the error it ends with, if
    /// any.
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
                    if message.contains("cut short")
            ),
            "{case}: {error:?}"
        );
    }

    #[test]
    fn a_plain_file_cut_anywhere_but_between_records_ends_with_an_error() {
        let whole = plain(RECORDS);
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
        let whole = frame(&plain(RECORDS));
        assert_eq!(read::<TradeMsg>(&whole), (RECORDS, None));
        for length in 0..whole.len() {
            let (_, error) = read::<TradeMsg>(&whole[..length]);
            assert_cut_short(error, &format!("{length} of {} bytes", whole.len()));
        }
    }

    #[test]
    fn a_file_longer_than_the_read_buffer_gives_every_record() {
        // Several times the decoder's 64 KiB buffer, so some records span two reads.
        let records = 5_000;
        let whole = plain(records);
        assert_eq!(read::<TradeMsg>(&whole), (records, None));
        assert_eq!(read::<TradeMsg>(&frame(&whole)), (records, None));

        let (count, error) = read::<TradeMsg>(&whole[..whole.len() - 1]);
        assert_eq!(count, records - 1);
        assert_cut_short(error, "without its last byte");
    }

    #[test]
    fn a_file_of_two_compressed_frames_is_whole_only_with_all_of_the_second() {
        let whole = plain(RECORDS);
        let (start, last) = whole.split_at(whole.len() - size_of::<TradeMsg>());
        let (first, second) = (frame(start), frame(last));
        let both = [first.as_slice(), second.as_slice()].concat();

        assert_eq!(read::<TradeMsg>(&both), (RECORDS, None));
        // Cut between the two, nothing tells it from a complete, shorter file.
        assert_eq!(read::<TradeMsg>(&first), (RECORDS - 1, None));
        for length in first.len() + 1..both.len() {
            let (_, error) = read::<TradeMsg>(&both[..length]);
            assert_cut_short(error, &format!("{length} of {} bytes", both.len()));
        }
    }

    #[test]
    fn a_record_of_another_type_is_an_error_and_the_file_goes_on() {
        let trades = plain(RECORDS);
        let candle = OhlcvMsg {
            hd: RecordHeader::new::<OhlcvMsg>(rtype::OHLCV_1S, 1, 42, 1_000),
            open: 1,
            high: 1,
            low: 1,
            close: 1,
            volume: 1,
        };
        let (start, last) = trades.split_at(trades.len() - size_of::<TradeMsg>());
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("mixed.dbn");
        std::fs::write(&path, [start, candle.as_ref(), last].concat()).unwrap();
        let mut file = DbnFile::open(&path).unwrap();

        for _ in 1..RECORDS {
            assert!(matches!(file.next_record::<TradeMsg>(), Ok(Some(_))));
        }
        let error = file.next_record::<TradeMsg>().unwrap_err();
        assert!(
            matches!(
                error,
                DataError::Databento {
                    kind: DatabentoErrorKind::Decode,
                    ..
                }
            ),
            "{error:?}"
        );
        assert!(matches!(file.next_record::<TradeMsg>(), Ok(Some(_))));
        assert!(matches!(file.next_record::<TradeMsg>(), Ok(None)));
    }

    #[test]
    fn only_an_interrupted_read_is_tried_again() {
        /// Gives its errors, last first, then one byte a read.
        struct Failing(Vec<io::ErrorKind>);
        impl Read for Failing {
            fn read(&mut self, _: &mut [u8]) -> io::Result<usize> {
                self.0.pop().map_or(Ok(1), |kind| Err(kind.into()))
            }
        }

        let mut reader = Failing(vec![
            io::ErrorKind::PermissionDenied,
            io::ErrorKind::Interrupted,
            io::ErrorKind::Interrupted,
        ]);
        let error = read_uninterrupted(&mut reader, &mut [0]).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::PermissionDenied);
        assert_eq!(read_uninterrupted(&mut reader, &mut [0]).unwrap(), 1);
    }

    #[test]
    fn a_damaged_compressed_frame_is_not_reported_as_cut_short() {
        // The second frame starts whole, so the file opens, with a block of the reserved type.
        let whole = plain(RECORDS);
        let mut bytes = frame(&whole);
        let magic_descriptor_window = [0x28, 0xb5, 0x2f, 0xfd, 0x00, 0x58];
        bytes.extend(magic_descriptor_window);
        bytes.extend([0x07, 0x00, 0x00, 0x00]);
        let (count, error) = read::<TradeMsg>(&bytes);
        assert_eq!(count, RECORDS);
        assert!(
            matches!(
                &error,
                Some(DataError::Databento { kind: DatabentoErrorKind::Decode, message, .. })
                    if !message.contains("cut short")
            ),
            "{error:?}"
        );
    }

    #[test]
    fn a_record_too_short_for_its_type_ends_the_file() {
        let mut bytes = plain(RECORDS);
        // The second record's length, in 4-byte words: a header and nothing else.
        let second = bytes.len() - 2 * size_of::<TradeMsg>();
        bytes[second] = 4;
        // `read` checks that nothing follows the error.
        let (count, error) = read::<TradeMsg>(&bytes);
        assert_eq!(count, 1);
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
        let mut bytes = plain(RECORDS);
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
