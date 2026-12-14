//! `sidear_io`: native Audio I/O library for Sidear (CLI + Desktop host).
//!
//! Exposes OS-level self-excluded loopback capture (`sys`), continuous ambient mic (`mic`),
//! WebRTC AEC3 echo cancellation, Push-to-Talk query track (`ptt`, `?role=query`),
//! dual-track audio level metering & telemetry, cross-platform device enumeration,
//! Single Playback Authority (`media.out`), and optional RAII audio ducking.

pub mod aec;
pub mod backend;
pub mod config;
pub mod playback;
pub mod protocol;
pub mod runtime;
