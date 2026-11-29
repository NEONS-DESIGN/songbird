#![allow(missing_docs)]

use crate::{
    driver::tasks::mixer::InternalTrack,
    input::{Compose, Parsed},
    tracks::TrackHandle,
};

#[allow(dead_code)] // We don't read because all we are doing is dropping.
pub enum DisposalMessage {
    Track(Box<InternalTrack>),
    Handle(TrackHandle),
    /// Local patch: an input left over when a seek failed.
    Input(Box<Parsed>, Option<Box<dyn Compose>>),
}
