//! Serves Cursor's `RunPoll` fallback transport from the same replayable output
//! as `RunSSE`.
//!
//! The client first polls with `start_request = true`, then re-polls with a
//! fresh `BidiPollRequest` whenever the previous stream ends. Sequence numbers
//! must be continuous across those re-polls, so the next seqno is kept in the
//! transport registry keyed by request id.

use std::convert::Infallible;

use axum::{
    body::Body,
    http::{header, HeaderValue, Response, StatusCode},
};
use bytes::Bytes;

use crate::{
    cursor::{
        protocol::{connect, proto::agent::v1 as agent},
        transport::TransportRegistry,
    },
    Result,
};

pub async fn stream(
    registry: &TransportRegistry,
    request_id: &str,
    start_request: bool,
) -> Result<Response<Body>> {
    let handle = registry.get_or_create(request_id).await?;
    if start_request {
        registry.set_poll_cursor(request_id, 0).await;
    }
    let start = registry.poll_cursor(request_id).await;
    let receiver = handle.subscribe();
    let registry = registry.clone();
    let request_id = request_id.to_string();

    let body_stream = async_stream::stream! {
        let mut receiver = receiver;
        let mut index: u64 = 0;
        let mut finished = false;
        while let Some(frame) = receiver.recv().await {
            let (responses, next, terminal) = convert_frame(&frame, start, index);
            index = next;
            if !responses.is_empty() {
                registry.set_poll_cursor(&request_id, index).await;
            }
            for response in responses {
                match connect::encode_message(&response) {
                    Ok(bytes) => yield Ok::<Bytes, Infallible>(bytes),
                    Err(error) => {
                        tracing::warn!(%error, "failed to encode RunPoll response");
                        return;
                    }
                }
            }
            if terminal {
                finished = true;
                break;
            }
        }
        if finished {
            registry.clear_poll_cursor(&request_id).await;
        } else {
            registry.set_poll_cursor(&request_id, index).await;
        }
        yield Ok(connect::encode_end_stream());
    };

    let mut response = Response::new(Body::from_stream(body_stream));
    *response.status_mut() = StatusCode::OK;
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/connect+proto"),
    );
    Ok(response)
}

/// Converts one Connect-framed transport chunk into `BidiPollResponse`s.
/// Returns the responses, the next seqno, and whether the run ended.
fn convert_frame(
    frame: &Bytes,
    start: u64,
    mut index: u64,
) -> (Vec<agent::BidiPollResponse>, u64, bool) {
    let mut responses = Vec::new();
    let Ok(frames) = connect::decode_frames(frame) else {
        return (responses, index, false);
    };
    for (flags, payload) in frames {
        if flags & connect::END_STREAM_FLAG != 0 {
            responses.push(agent::BidiPollResponse {
                seqno: index as i64,
                data: String::new(),
                eof: Some(true),
            });
            return (responses, index, true);
        }
        if index >= start {
            responses.push(agent::BidiPollResponse {
                seqno: index as i64,
                data: hex::encode(&payload),
                eof: None,
            });
        }
        index += 1;
    }
    (responses, index, false)
}

#[cfg(test)]
mod tests {
    use prost::Message;

    use super::*;
    use crate::cursor::protocol::proto::agent::v1 as agent;

    fn message_frame(text: &str) -> Bytes {
        connect::encode_message(&agent::AgentServerMessage {
            message: Some(agent::agent_server_message::Message::InteractionUpdate(
                agent::InteractionUpdate {
                    message: Some(agent::interaction_update::Message::TextDelta(
                        agent::TextDeltaUpdate {
                            text: text.into(),
                            is_server_notice: false,
                        },
                    )),
                },
            )),
            ..Default::default()
        })
        .unwrap()
    }

    #[test]
    fn replays_from_the_requested_seqno() {
        let first = message_frame("a");
        let second = message_frame("b");
        let (responses, next, ended) = convert_frame(&first, 1, 0);
        assert!(responses.is_empty());
        assert_eq!(next, 1);
        assert!(!ended);

        let (responses, next, ended) = convert_frame(&second, 1, 1);
        assert_eq!(responses.len(), 1);
        assert_eq!(responses[0].seqno, 1);
        assert!(!responses[0].data.is_empty());
        assert_eq!(next, 2);
        assert!(!ended);
    }

    #[test]
    fn end_stream_becomes_eof() {
        let (responses, _, ended) = convert_frame(&connect::encode_end_stream(), 0, 3);
        assert!(ended);
        assert_eq!(responses.len(), 1);
        assert_eq!(responses[0].eof, Some(true));
        assert_eq!(responses[0].seqno, 3);
    }

    #[test]
    fn payload_is_hex_encoded_agent_server_message() {
        let (responses, _, _) = convert_frame(&message_frame("hello"), 0, 0);
        let raw = hex::decode(&responses[0].data).unwrap();
        let decoded = agent::AgentServerMessage::decode(raw.as_slice()).unwrap();
        assert!(matches!(
            decoded.message,
            Some(agent::agent_server_message::Message::InteractionUpdate(_))
        ));
    }
}
