//! Event stub — neither Raydium AMM nor CLMM emit Anchor events.
//! DecodedEvent is kept as a type so DecodedInstruction.event compiles,
//! but it will always be None in this bot.

use serde::Serialize;

#[derive(Debug, Clone, Serialize, PartialEq)]
pub enum DecodedEvent {}
