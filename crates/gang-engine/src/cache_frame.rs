//! Prefix-first admission for a gRPC request carrying one message.

use std::pin::Pin;
use std::task::{Context, Poll};

use axum::body::Body;
use bytes::Bytes;
use http_body_util::BodyExt as _;
use hyper::body::{Body as HttpBody, Frame};
use tonic::Status;

const HEADER_LEN: usize = 5;

pub(crate) struct CacheFrame {
    len: usize,
    prefix: Option<Bytes>,
    first: Option<Bytes>,
    rest: Body,
}

impl CacheFrame {
    pub(crate) async fn read_prefix(mut body: Body) -> Result<Self, Status> {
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
                let [_, first, second, third, fourth] = header;
                let len = u32::from_be_bytes([first, second, third, fourth]) as usize;
                return Ok(Self {
                    len,
                    prefix,
                    first: Some(data),
                    rest: body,
                });
            }
            filled += copied;
        }
        Err(Status::internal("missing gRPC request message header"))
    }

    pub(crate) const fn len(&self) -> usize {
        self.len
    }

    pub(crate) fn into_body(self) -> Body {
        Body::new(SingleMessage {
            remaining: self.len.saturating_add(HEADER_LEN),
            frame: self,
        })
    }
}

struct SingleMessage {
    frame: CacheFrame,
    remaining: usize,
}

impl HttpBody for SingleMessage {
    type Data = Bytes;
    type Error = axum::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Self::Error>>> {
        let frame = if let Some(data) = self.frame.prefix.take().or_else(|| self.frame.first.take())
        {
            Frame::data(data)
        } else {
            let Some(frame) = std::task::ready!(Pin::new(&mut self.frame.rest).poll_frame(cx))
            else {
                return Poll::Ready(None);
            };
            frame?
        };
        if let Some(data) = frame.data_ref() {
            let Some(remaining) = self.remaining.checked_sub(data.len()) else {
                return Poll::Ready(Some(Err(axum::Error::new(Status::invalid_argument(
                    "gRPC request contains data beyond its single message",
                )))));
            };
            self.remaining = remaining;
        }
        Poll::Ready(Some(Ok(frame)))
    }
}
