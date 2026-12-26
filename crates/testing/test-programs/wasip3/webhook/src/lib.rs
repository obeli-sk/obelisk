use wasip3::http::types::{ErrorCode, Fields, Request, Response, Scheme};
use wasip3::wit_bindgen::StreamResult;
use wasip3::{wit_bindgen, wit_future, wit_stream};

struct Component;

impl wasip3::exports::http::handler::Guest for Component {
    async fn handle(request: Request) -> Result<Response, ErrorCode> {
        let path = request.get_path_with_query();
        // `/sized-echo` declares a body longer than it will ever send.
        let sized = path.as_deref() == Some("/sized-echo");
        let echo = sized || path.as_deref() == Some("/echo");
        let greeting = if path.as_deref().is_some_and(|path| path.starts_with("/url")) {
            let scheme = match request.get_scheme() {
                Some(Scheme::Http) => "http",
                Some(Scheme::Https) => "https",
                Some(Scheme::Other(_)) | None => "",
            };
            let authority = request.get_authority().unwrap_or_default();
            format!("{scheme}://{authority}{}", path.unwrap_or_default())
        } else {
            "Hello from WASIp3".to_string()
        };
        let (mut body_tx, body_rx) = wit_stream::new();
        let (body_result_tx, body_result_rx) = wit_future::new(|| Ok(None));
        let headers = Fields::new();
        if sized {
            headers.append("content-length", b"1000").unwrap();
        }
        let (response, _response_result) = Response::new(headers, Some(body_rx), body_result_rx);
        drop(body_result_tx);
        if echo {
            // Echo each request chunk as soon as it arrives.
            let (request_result_tx, request_result_rx) = wit_future::new(|| Ok(()));
            let (mut request_body, _trailers) = Request::consume_body(request, request_result_rx);
            wit_bindgen::spawn_local(async move {
                let mut buf = Vec::with_capacity(1024);
                loop {
                    let (result, chunk) = request_body.read(buf).await;
                    if !matches!(result, StreamResult::Complete(_)) {
                        break;
                    }
                    let remaining = body_tx.write_all(chunk.clone()).await;
                    assert!(remaining.is_empty());
                    buf = chunk;
                    buf.clear();
                }
                drop(request_result_tx);
            });
        } else {
            wit_bindgen::spawn_local(async move {
                let remaining = body_tx.write_all(greeting.into_bytes()).await;
                assert!(remaining.is_empty());
            });
        }
        Ok(response)
    }
}

wasip3::http::service::export!(Component);
