//! Global fail-fast admission for public cache RPCs, held through response trailers.

use std::sync::Arc;

use axum::extract::{Request, State};
use axum::middleware::Next;
use axum::response::Response;
use tokio::sync::Semaphore;
use tonic::Status;

use crate::standing::hold;

pub(crate) async fn admit(
    State(limit): State<Arc<Semaphore>>,
    request: Request,
    next: Next,
) -> Response {
    let Ok(permit) = limit.try_acquire_owned() else {
        return Status::resource_exhausted("public cache RPC limit reached").into_http();
    };
    hold(next.run(request).await, permit)
}

#[cfg(test)]
mod tests {
    use std::convert::Infallible;
    use std::sync::Arc;

    use axum::Router;
    use axum::body::Body;
    use axum::routing::get;
    use bytes::Bytes;
    use tokio::sync::Semaphore;
    use tower::ServiceExt as _;

    #[tokio::test]
    async fn a_cancelled_response_stream_releases_its_rpc_permit() {
        let router = Router::new()
            .route(
                "/cache",
                get(|| async {
                    Body::from_stream(futures::stream::pending::<Result<Bytes, Infallible>>())
                }),
            )
            .layer(axum::middleware::from_fn_with_state(
                Arc::new(Semaphore::new(1)),
                super::admit,
            ));
        let request = || {
            http::Request::get("/cache")
                .body(Body::empty())
                .expect("request")
        };
        let first = router
            .clone()
            .oneshot(request())
            .await
            .expect("first request");
        assert_eq!(first.status(), http::StatusCode::OK);
        let denied = router
            .clone()
            .oneshot(request())
            .await
            .expect("overload response");
        assert_eq!(denied.headers()["grpc-status"], "8");
        drop(first);
        let admitted = router.oneshot(request()).await.expect("permit recovered");
        assert!(!admitted.headers().contains_key("grpc-status"));
        assert_eq!(admitted.status(), http::StatusCode::OK);
    }
}
