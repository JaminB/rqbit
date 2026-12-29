// Modified by JaminB, 2026: http_client and way_out_tests.

mod http_client;
mod tracker_comms;
mod tracker_comms_http;
mod tracker_comms_udp;
#[cfg(test)]
mod way_out_tests;

pub use http_client::HttpClient;
pub use tracker_comms::*;
pub use tracker_comms_udp::UdpTrackerClient;
