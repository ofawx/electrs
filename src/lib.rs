#[macro_use]
extern crate anyhow;

#[macro_use]
extern crate log;

#[macro_use]
extern crate serde_derive;

mod config;
mod daemon;
mod electrum;
mod mempool;
#[allow(dead_code)]
mod net;
mod merkle;
mod metrics;
mod server;
mod signals;
mod status;
#[allow(dead_code)]
mod subscriptions;
mod thread;
mod tracker;
mod types;

pub use server::run;

use bindex::bitcoin;
use bindex::bitcoin_slices;
