//! WASIp2 webhook streaming its request body back. `/sized-echo` declares a response body
//! longer than it will ever send.
use wstd::http::body::Body;
use wstd::http::{Error, Request, Response, StatusCode};

#[wstd::http_server]
async fn main(request: Request<Body>) -> Result<Response<Body>, Error> {
    let mut response = Response::builder().status(StatusCode::OK);
    if request.uri().path() == "/sized-echo" {
        response = response.header("content-length", "1000");
    }
    let body = Body::from_http_body(request.into_body().into_boxed_body());
    Ok(response.body(body)?)
}
