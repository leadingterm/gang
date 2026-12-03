//! Prefix-first admission and request-body deadlines for cache gRPCs.

use std::future::Future as _;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use axum::body::Body;
use bytes::Bytes;
use gang_clock::{Clock, Sleep, Tick};
use http::HeaderMap;
use http_body_util::BodyExt as _;
use hyper::body::{Body as HttpBody, Frame};
use tonic::Status;

const HEADER_LEN: usize = 5;

pub(crate) const fn framed_len(payload: u64) -> u64 {
    payload.saturating_add(HEADER_LEN as u64)
}

pub(crate) fn grpc_timeout(headers: &HeaderMap) -> Option<Duration> {
    let (unit, digits) = headers.get("grpc-timeout")?.as_bytes().split_last()?;
    if digits.is_empty() || digits.len() > 8 || !digits.iter().all(u8::is_ascii_digit) {
        return None;
    }
    let value = digits
        .iter()
        .fold(0_u64, |value, digit| value * 10 + u64::from(digit - b'0'));
    match unit {
        b'H' => Some(Duration::from_hours(value)),
        b'M' => Some(Duration::from_mins(value)),
        b'S' => Some(Duration::from_secs(value)),
        b'm' => Some(Duration::from_millis(value)),
        b'u' => Some(Duration::from_micros(value)),
        b'n' => Some(Duration::from_nanos(value)),
        _ => None,
    }
}

pub(crate) fn body_deadline_exceeded() -> Status {
    Status::deadline_exceeded("cache gRPC request body deadline exceeded")
}

pub(crate) enum AfterFirstMessage {
    Unary,
    ClientDeadlineUnchanged,
    NoDeadline,
    ClientDeadline { clock: Arc<dyn Clock>, at: Tick },
}

pub(crate) struct CacheFrame {
    len: usize,
    prefix: Option<Bytes>,
    first: Option<Bytes>,
    rest: Body,
}

impl CacheFrame {
    pub(crate) async fn read_prefix(
        mut body: Body,
        allow_empty: bool,
    ) -> Result<Option<Self>, Status> {
        let mut header = [0_u8; HEADER_LEN];
        let mut filled = 0;
        while let Some(frame) = body.frame().await {
            let frame = frame.map_err(|error| Status::from_error(Box::new(error)))?;
            let Ok(mut data) = frame.into_data() else {
                break;
            };
            let needed = HEADER_LEN - filled;
            let copied = needed.min(data.len());
            header[filled..filled + copied].copy_from_slice(&data[..copied]);
            if copied == needed {
                let prefix = (filled != 0).then(|| Bytes::copy_from_slice(&header));
                if prefix.is_some() {
                    data = data.split_off(copied);
                }
                let [compression, first, second, third, fourth] = header;
                match compression {
                    0 => (),
                    1 => {
                        return Err(Status::unimplemented(
                            "compressed gRPC messages are not supported by the public cache",
                        ));
                    }
                    _ => return Err(Status::internal("invalid gRPC compression flag")),
                }
                let len = u32::from_be_bytes([first, second, third, fourth]) as usize;
                return Ok(Some(Self {
                    len,
                    prefix,
                    first: (!data.is_empty()).then_some(data),
                    rest: body,
                }));
            }
            filled += copied;
        }
        if allow_empty && filled == 0 {
            return Ok(None);
        }
        Err(Status::internal("missing gRPC request message header"))
    }

    pub(crate) const fn len(&self) -> usize {
        self.len
    }

    pub(crate) fn into_body(
        self,
        deadline: Pin<Box<Sleep>>,
        after_first: AfterFirstMessage,
    ) -> Body {
        Body::new(RequestBody {
            remaining: Some(self.len.saturating_add(HEADER_LEN)),
            prefix: self.prefix,
            first: self.first,
            rest: self.rest,
            deadline: Some(deadline),
            after_first: Some(after_first),
        })
    }
}

struct RequestBody {
    remaining: Option<usize>,
    prefix: Option<Bytes>,
    first: Option<Bytes>,
    rest: Body,
    deadline: Option<Pin<Box<Sleep>>>,
    after_first: Option<AfterFirstMessage>,
}

impl RequestBody {
    fn consume(&mut self, bytes: usize) -> Result<(), Status> {
        let Some(remaining) = &mut self.remaining else {
            return Ok(());
        };
        if bytes > *remaining && matches!(self.after_first, Some(AfterFirstMessage::Unary)) {
            return Err(Status::invalid_argument(
                "gRPC request contains data beyond its single message",
            ));
        }
        *remaining = remaining.saturating_sub(bytes);
        if *remaining == 0 && !matches!(self.after_first, Some(AfterFirstMessage::Unary)) {
            self.remaining = None;
            match self.after_first.take() {
                Some(AfterFirstMessage::NoDeadline) => self.deadline = None,
                Some(AfterFirstMessage::ClientDeadline { clock, at }) => {
                    if let Some(deadline) = &mut self.deadline {
                        deadline.as_mut().set(clock.sleep_until(at));
                    }
                }
                _ => (),
            }
        }
        Ok(())
    }
}

impl HttpBody for RequestBody {
    type Data = Bytes;
    type Error = axum::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Self::Error>>> {
        if self
            .deadline
            .as_mut()
            .is_some_and(|deadline| deadline.as_mut().poll(cx).is_ready())
        {
            self.deadline = None;
            self.rest = Body::empty();
            self.prefix = None;
            self.first = None;
            return Poll::Ready(Some(Err(axum::Error::new(body_deadline_exceeded()))));
        }
        let frame = if let Some(data) = self.prefix.take().or_else(|| self.first.take()) {
            Frame::data(data)
        } else {
            let Some(frame) = std::task::ready!(Pin::new(&mut self.rest).poll_frame(cx)) else {
                self.deadline = None;
                return Poll::Ready(None);
            };
            frame?
        };
        if let Some(data) = frame.data_ref() {
            self.consume(data.len()).map_err(axum::Error::new)?;
        }
        Poll::Ready(Some(Ok(frame)))
    }
}
