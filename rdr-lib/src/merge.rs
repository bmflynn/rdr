use std::{io::Write, path::PathBuf};

use ccsds::spacepacket::timecode::StaticTimeDecoder;
use ccsds::spacepacket::Merger;
use ccsds::timecode::cds;
use ccsds::Result;

/// Merge JPSS spacepacket files into `writer`.
///
/// The merged output will be sorted by time and apid.
pub fn jpss_merge<W: Write>(files: &[PathBuf], writer: W) -> Result<()> {
    let time_decoder = StaticTimeDecoder::new(cds::Decoder::new(2, 2));

    Merger::new(files.to_vec(), time_decoder)
        // Necessary VIIRS apid order
        .with_apid_order(&[826, 821])
        .merge(writer)
}
