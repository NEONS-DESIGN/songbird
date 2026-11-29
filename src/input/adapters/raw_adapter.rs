use crate::input::{AudioStream, Input, LiveInput};
use byteorder::{LittleEndian, WriteBytesExt};
use std::io::{ErrorKind as IoErrorKind, Read, Result as IoResult, Seek, SeekFrom, Write};
use symphonia::core::io::MediaSource;

// format header is a magic string, followed by two LE u32s (sample rate, channel count)
const FMT_HEADER: &[u8; 16] = b"SbirdRaw\0\0\0\0\0\0\0\0";

/// Adapter around a raw, interleaved, `f32` PCM byte stream.
///
/// This may be used to port legacy songbird audio sources to be compatible with
/// the symphonia backend, particularly those with unknown length (making WAV
/// unsuitable).
///
/// The format is described in [`RawReader`].
///
/// [`RawReader`]: crate::input::codecs::RawReader
pub struct RawAdapter<A> {
    prepend: [u8; 16],
    inner: A,
    pos: u64,
}

impl<A: MediaSource> RawAdapter<A> {
    /// Wrap an input PCM byte source to be readable by symphonia.
    pub fn new(audio_source: A, sample_rate: u32, channel_count: u32) -> Self {
        let mut prepend: [u8; 16] = *FMT_HEADER;
        let mut write_space = &mut prepend[8..];

        write_space
            .write_u32::<LittleEndian>(sample_rate)
            .expect("Prepend buffer is sized to include enough space for sample rate.");
        write_space
            .write_u32::<LittleEndian>(channel_count)
            .expect("Prepend buffer is sized to include enough space for number of channels.");

        Self {
            prepend,
            inner: audio_source,
            pos: 0,
        }
    }
}

impl<A: MediaSource> Read for RawAdapter<A> {
    fn read(&mut self, mut buf: &mut [u8]) -> IoResult<usize> {
        let out = if self.pos < self.prepend.len() as u64 {
            let upos = self.pos as usize;
            let remaining = self.prepend.len() - upos;
            let to_write = buf.len().min(remaining);

            buf.write(&self.prepend[upos..][..to_write])
        } else {
            self.inner.read(buf)
        };

        if let Ok(n) = out {
            self.pos += n as u64;
        }

        out
    }
}

impl<A: MediaSource> Seek for RawAdapter<A> {
    fn seek(&mut self, pos: SeekFrom) -> IoResult<u64> {
        if self.is_seekable() {
            let target_pos = match pos {
                SeekFrom::Start(p) => p,
                SeekFrom::End(_) => return Err(IoErrorKind::Unsupported.into()),
                // Local patch: only a negative offset past the start is invalid. Any
                // positive offset larger than the current position was rejected.
                SeekFrom::Current(p) => self
                    .pos
                    .checked_add_signed(p)
                    .ok_or(IoErrorKind::InvalidInput)?,
            };

            // Local patch: the inner source does not contain the header, so positions
            // past it must be shifted back by its length (and forward again on return).
            let header_len = self.prepend.len() as u64;
            let out = if target_pos <= header_len {
                self.inner.rewind().map(|()| target_pos)
            } else {
                self.inner
                    .seek(SeekFrom::Start(target_pos - header_len))
                    .map(|a| a + header_len)
            };

            if let Ok(new_pos) = out {
                self.pos = new_pos;
            }

            out
        } else {
            Err(IoErrorKind::Unsupported.into())
        }
    }
}

impl<A: MediaSource> MediaSource for RawAdapter<A> {
    fn is_seekable(&self) -> bool {
        self.inner.is_seekable()
    }

    fn byte_len(&self) -> Option<u64> {
        self.inner.byte_len().map(|m| m + self.prepend.len() as u64)
    }
}

impl<A: MediaSource + Send + Sync + 'static> From<RawAdapter<A>> for Input {
    fn from(val: RawAdapter<A>) -> Self {
        let live = LiveInput::Raw(AudioStream {
            input: Box::new(val),
        });

        Input::Live(live, None)
    }
}

// Local patch: seeks must account for the header, and allow forward relative seeks.
#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;

    const DATA_LEN: u8 = 100;
    const SAMPLE_RATE: u32 = 48_000;
    const CHANNELS: u32 = 2;

    fn adapter() -> RawAdapter<Cursor<Vec<u8>>> {
        RawAdapter::new(Cursor::new((0..DATA_LEN).collect()), SAMPLE_RATE, CHANNELS)
    }

    fn next_byte(adapter: &mut RawAdapter<Cursor<Vec<u8>>>) -> u8 {
        let mut byte = [0u8; 1];
        adapter.read_exact(&mut byte).unwrap();
        byte[0]
    }

    #[test]
    fn seek_skips_header_in_inner_source() {
        let header_len = FMT_HEADER.len() as u64;
        let mut adapter = adapter();

        assert_eq!(
            adapter.seek(SeekFrom::Start(header_len + 10)).unwrap(),
            header_len + 10
        );
        assert_eq!(next_byte(&mut adapter), 10);

        assert_eq!(adapter.seek(SeekFrom::Current(5)).unwrap(), header_len + 16);
        assert_eq!(next_byte(&mut adapter), 16);

        assert_eq!(
            adapter.seek(SeekFrom::Start(header_len)).unwrap(),
            header_len
        );
        assert_eq!(next_byte(&mut adapter), 0);

        assert_eq!(adapter.seek(SeekFrom::Start(0)).unwrap(), 0);
        assert_eq!(next_byte(&mut adapter), FMT_HEADER[0]);

        // From position 1, a forward seek past the current position must be allowed.
        assert_eq!(adapter.seek(SeekFrom::Current(20)).unwrap(), 21);
        assert_eq!(next_byte(&mut adapter), 21 - FMT_HEADER.len() as u8);

        let err = adapter.seek(SeekFrom::Current(-100)).unwrap_err();
        assert_eq!(err.kind(), IoErrorKind::InvalidInput);
    }
}
