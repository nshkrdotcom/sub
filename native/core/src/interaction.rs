//! Bounded observations and lifecycle requests across the custody boundary.
//! No carrier, endpoint, native handle, buffer, or process identity lives here.
use crate::retention::Summary;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct InteractionFacts {
    pub selected: bool,
    pub failed: bool,
    pub drained: bool,
    pub output_complete: bool,
    pub accepted_input: u64,
    pub written_input: u64,
    pub stdin_closed: bool,
    pub close_requested: bool,
    pub retained_bytes: usize,
    pub streams: [Option<Summary>; 2],
}
impl Default for InteractionFacts {
    fn default() -> Self {
        Self {
            selected: false,
            failed: false,
            drained: true,
            output_complete: true,
            accepted_input: 0,
            written_input: 0,
            stdin_closed: true,
            close_requested: false,
            retained_bytes: 0,
            streams: [None, None],
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct InteractionEffects {
    pub cancel_input: bool,
    pub drain: Option<bool>,
}
impl InteractionEffects {
    pub fn begin_drain(&mut self, cancelled: bool) {
        self.drain = Some(self.drain.unwrap_or(false) || cancelled);
    }
}

/// Counts supplied by the product from concrete owned endpoints and buffers.
/// They do not confer custody or prove kernel cleanup outside those owners.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ResourceFacts {
    pub engines: usize,
    pub readers: usize,
    pub writers: usize,
    pub retention_engines: usize,
    pub drain_timers: usize,
    pub scratch_bytes: usize,
    pub data_listeners: usize,
    pub data_live: usize,
    pub data_retiring: usize,
    pub data_candidates: usize,
}
