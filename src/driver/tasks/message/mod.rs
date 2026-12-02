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

use super::events::EventTaskState;
use crate::driver::dave_stats::DaveTxStats;
use flume::Sender;
use std::sync::Arc;
use tokio::{spawn, sync::Mutex as AsyncMutex};
use tracing::{trace, warn};

#[derive(Clone, Debug)]
pub struct Interconnect {
    pub core: Sender<CoreMessage>,
    pub events: Sender<EventMessage>,
    pub mixer: Sender<MixerMessage>,
    pub(crate) dave_tx_stats: Arc<DaveTxStats>,
    // Local patch: the global and per-track event handlers live outside the event task, so
    // that a restarted task (after the old one died) keeps the user's handlers.
    pub(crate) global_events: Arc<AsyncMutex<EventTaskState>>,
}

impl Interconnect {
    pub fn poison(&self) {
        drop(self.events.send(EventMessage::Poison));
    }

    pub fn poison_all(&self) {
        drop(self.mixer.send(MixerMessage::Poison));
        self.poison();
    }

    /// Sends a message to the event task, restarting the task first if it has died.
    ///
    /// Local patch: messages from the driver's core (adding or removing global handlers,
    /// connect/disconnect events) were dropped while the event task was dead, so e.g. a
    /// `remove_all_global_events` followed by new handlers was lost, and the old handlers
    /// came back once the mixer restarted the task. The task now restarts at once, on the
    /// shared global handlers, and gets the message in order.
    pub fn send_event(&mut self, msg: EventMessage) {
        if let Err(flume::SendError(msg)) = self.events.send(msg) {
            warn!("Event task was not running; restarting it.");
            self.restart_volatile_internals();
            drop(self.events.send(msg));
        }
    }

    pub fn restart_volatile_internals(&mut self) {
        self.poison();

        let (evt_tx, evt_rx) = flume::unbounded();

        self.events = evt_tx;

        let global_events = self.global_events.clone();
        let mixer = self.mixer.downgrade();
        spawn(async move {
            trace!("Event processor restarted.");
            super::events::runner(evt_rx, global_events, mixer, true).await;
            trace!("Event processor finished.");
        });

        // Make mixer aware of new targets...
        drop(
            self.mixer
                .send(MixerMessage::ReplaceInterconnect(self.clone())),
        );
    }
}
