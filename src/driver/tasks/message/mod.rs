#![allow(missing_docs)]

mod core;
mod disposal;
mod events;
mod mixer;
#[cfg(feature = "receive")]
mod udp_rx;
mod ws;

#[cfg(feature = "receive")]
pub use self::udp_rx::*;
pub use self::{core::*, disposal::*, events::*, mixer::*, ws::*};

use crate::{driver::dave_stats::DaveTxStats, events::GlobalEvents};
use flume::Sender;
use std::sync::Arc;
use tokio::{spawn, sync::Mutex as AsyncMutex};
use tracing::trace;

#[derive(Clone, Debug)]
pub struct Interconnect {
    pub core: Sender<CoreMessage>,
    pub events: Sender<EventMessage>,
    pub mixer: Sender<MixerMessage>,
    pub(crate) dave_tx_stats: Arc<DaveTxStats>,
    // Local patch: the global event handlers live outside the event task, so that a
    // restarted task (after the old one died) keeps the user's handlers.
    pub(crate) global_events: Arc<AsyncMutex<GlobalEvents>>,
}

impl Interconnect {
    pub fn poison(&self) {
        drop(self.events.send(EventMessage::Poison));
    }

    pub fn poison_all(&self) {
        drop(self.mixer.send(MixerMessage::Poison));
        self.poison();
    }

    pub fn restart_volatile_internals(&mut self) {
        self.poison();

        let (evt_tx, evt_rx) = flume::unbounded();

        self.events = evt_tx;

        let global_events = self.global_events.clone();
        spawn(async move {
            trace!("Event processor restarted.");
            super::events::runner(evt_rx, global_events).await;
            trace!("Event processor finished.");
        });

        // Make mixer aware of new targets...
        drop(
            self.mixer
                .send(MixerMessage::ReplaceInterconnect(self.clone())),
        );
    }
}
