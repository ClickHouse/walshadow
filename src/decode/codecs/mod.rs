//! PG datum decoders and output formatters, grouped by type family
//! Decode varlena bodies without outer headers, fixed-width datums as stored

mod array;
mod error;
mod fixed;
mod inet;
mod interval;
mod jsonb;
mod numeric;
mod text_array;
mod time;
mod uuid;

pub use array::{ARRAY_ELEMS, ArrayBody, ArrayElem, array_elem, array_from_send};
pub use error::CodecError;
pub(crate) use fixed::{
    decode_tid, encode_tid, macaddr_to_text, macaddr8_to_text, parse_macaddr, parse_tid,
    tid_to_text,
};
pub use inet::{InetValue, PGSQL_AF_INET, PGSQL_AF_INET6, decode_inet};
pub use interval::{IntervalValue, decode_interval};
pub use jsonb::{decode_jsonb, jsonb_text_len, render_jsonb_text};
pub(crate) use numeric::{Numeric, parse_numeric, scaled_groups};
pub use numeric::{
    Special, numeric_body, numeric_from_text, numeric_special_body, numeric_text_len,
    render_numeric_text,
};
pub use text_array::decode_text_array;
pub(crate) use time::{format_time_us, timetz_to_text};
pub(crate) use uuid::uuid_to_ch_wire;

#[cfg(test)]
pub(crate) use array::tests::{send as array_send, stored as stored_array, stored_jsonb};
#[cfg(test)]
pub(crate) use text_array::text_array_body;
