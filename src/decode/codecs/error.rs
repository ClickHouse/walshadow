use thiserror::Error;

#[derive(Debug, Error, PartialEq, Eq)]
pub enum CodecError {
    #[error("truncated body at offset {offset}: need {need} bytes, have {have}")]
    Truncated {
        offset: usize,
        need: usize,
        have: usize,
    },
    #[error("malformed numeric: weight={weight} ndigits={ndigits} dscale={dscale}")]
    BadNumeric {
        weight: i32,
        ndigits: usize,
        dscale: i32,
    },
    #[error("malformed inet: family={family:#x} bits={bits} addr_len={addr_len}")]
    BadInet {
        family: u8,
        bits: u8,
        addr_len: usize,
    },
    #[error("malformed jsonb container: {0}")]
    BadJsonbContainer(&'static str),
    #[error("malformed array: {0}")]
    BadArray(&'static str),
    #[error("array element type {got}, column holds {want}")]
    ArrayElemType { want: u32, got: u32 },
}
