use std::io;
use std::time::Duration;

use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::{Client, Request, Router};

/// Default exchange budget for typed calls.
///
/// This is not an end-to-end application execution deadline.
const DEFAULT_CALL_BUDGET: Duration = Duration::from_secs(30);

/// Adapter implemented by the SDK for supported function signatures.
///
/// Applications normally use `Router::method` rather than implementing
/// this trait.
/// Adapter implemented by the SDK for supported function signatures.
pub trait Method<Arguments>: Send + Sync + 'static {
    fn invoke_encoded(&self, arguments: &[u8]) -> io::Result<Vec<u8>>;

    /// Ordinary handlers ignore request context by default.
    fn invoke_with_request(&self, _request: &Request, arguments: &[u8]) -> io::Result<Vec<u8>> {
        self.invoke_encoded(arguments)
    }
}

fn decode_arguments<T: DeserializeOwned>(bytes: &[u8]) -> io::Result<T> {
    serde_json::from_slice(bytes)
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "invalid method arguments"))
}

fn encode_result<T: Serialize>(result: &T) -> io::Result<Vec<u8>> {
    serde_json::to_vec(result)
        .map_err(|_| io::Error::other("method result could not be serialized"))
}

impl<F, R> Method<()> for F
where
    F: Fn() -> R + Send + Sync + 'static,
    R: Serialize,
{
    fn invoke_encoded(&self, arguments: &[u8]) -> io::Result<Vec<u8>> {
        decode_arguments::<()>(arguments)?;
        encode_result(&(self)())
    }
}

macro_rules! impl_method {
    ($($argument:ident : $value:ident),+) => {
        impl<F, R, $($argument),+> Method<($($argument,)+)> for F
        where
            F: Fn($($argument),+) -> R + Send + Sync + 'static,
            R: Serialize,
            $($argument: DeserializeOwned,)+
        {
            fn invoke_encoded(
                &self,
                arguments: &[u8],
            ) -> io::Result<Vec<u8>> {
                let ($($value,)+): ($($argument,)+) =
                    decode_arguments(arguments)?;

                encode_result(&(self)($($value),+))
            }
        }
    };
}

/// Signature marker for handlers receiving injected request context.
///
/// Applications do not need to name or construct this type.
#[doc(hidden)]
pub struct WithRequest<Arguments>(std::marker::PhantomData<fn() -> Arguments>);

impl<F, R> Method<WithRequest<()>> for F
where
    F: Fn(Request) -> R + Send + Sync + 'static,
    R: Serialize,
{
    fn invoke_encoded(&self, _arguments: &[u8]) -> io::Result<Vec<u8>> {
        Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "this method requires server request context",
        ))
    }

    fn invoke_with_request(&self, request: &Request, arguments: &[u8]) -> io::Result<Vec<u8>> {
        decode_arguments::<()>(arguments)?;

        encode_result(&(self)(request.clone()))
    }
}

macro_rules! impl_request_method {
    ($($argument:ident : $value:ident),+) => {
        impl<F, R, $($argument),+>
            Method<WithRequest<($($argument,)+)>> for F
        where
            F: Fn(Request, $($argument),+) -> R + Send + Sync + 'static,
            R: Serialize,
            $($argument: DeserializeOwned,)+
        {
            fn invoke_encoded(
                &self,
                _arguments: &[u8],
            ) -> io::Result<Vec<u8>> {
                Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "this method requires server request context",
                ))
            }

            fn invoke_with_request(
                &self,
                request: &Request,
                arguments: &[u8],
            ) -> io::Result<Vec<u8>> {
                let ($($value,)+): ($($argument,)+) =
                    decode_arguments(arguments)?;

                encode_result(&(self)(
                    request.clone(),
                    $($value),+
                ))
            }
        }
    };
}

impl_request_method!(A: a);
impl_request_method!(A: a, B: b);
impl_request_method!(A: a, B: b, C: c);
impl_request_method!(A: a, B: b, C: c, D: d);

impl_method!(A: a);
impl_method!(A: a, B: b);
impl_method!(A: a, B: b, C: c);
impl_method!(A: a, B: b, C: c, D: d);

impl Router {
    /// Registers a function or compatible closure.
    ///
    /// Supports zero through four owned, deserializable arguments,
    /// optionally preceded by a server-injected `Request`.
    ///
    /// The returned value must implement `Serialize`.
    pub fn method<Arguments, F>(&mut self, name: &str, function: F) -> io::Result<()>
    where
        F: Method<Arguments>,
    {
        self.register_request(name, move |request, arguments| {
            function.invoke_with_request(request, arguments)
        })
    }
}

impl Client {
    /// Calls a typed method with a default 30-second exchange budget.
    ///
    /// Use `()` for no arguments and `(value,)` for one argument.
    /// Calls are never automatically retried.
    pub fn invoke<A, R>(&mut self, method: &str, arguments: A) -> io::Result<R>
    where
        A: Serialize,
        R: DeserializeOwned,
    {
        self.invoke_with_budget(method, arguments, DEFAULT_CALL_BUDGET)
    }

    /// Calls a typed method with an explicit BRN exchange budget.
    pub fn invoke_with_budget<A, R>(
        &mut self,
        method: &str,
        arguments: A,
        budget: Duration,
    ) -> io::Result<R>
    where
        A: Serialize,
        R: DeserializeOwned,
    {
        let encoded = serde_json::to_vec(&arguments).map_err(|_| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "method arguments could not be serialized",
            )
        })?;

        let response = self.call(method, &encoded, budget)?;

        serde_json::from_slice(&response).map_err(|_| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "method response does not match the expected type",
            )
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ClientIdentity;

    fn hello(name: String) -> String {
        format!("Hello, {name}!")
    }

    fn age() -> u16 {
        25
    }

    fn add(a: u32, b: u32) -> u32 {
        a + b
    }

    #[test]
    fn invokes_function_without_arguments() {
        let encoded = age.invoke_encoded(b"null").unwrap();
        let value: u16 = serde_json::from_slice(&encoded).unwrap();

        assert_eq!(value, 25);
    }

    #[test]
    fn invokes_function_with_one_argument() {
        let encoded = hello.invoke_encoded(br#"["Thomas"]"#).unwrap();

        let value: String = serde_json::from_slice(&encoded).unwrap();

        assert_eq!(value, "Hello, Thomas!");
    }

    #[test]
    fn invokes_function_with_two_arguments() {
        let encoded = add.invoke_encoded(b"[20,22]").unwrap();
        let value: u32 = serde_json::from_slice(&encoded).unwrap();

        assert_eq!(value, 42);
    }

    #[test]
    fn rejects_wrong_argument_type() {
        assert!(hello.invoke_encoded(b"[123]").is_err());
    }

    #[test]
    fn rejects_wrong_argument_count() {
        assert!(add.invoke_encoded(b"[20]").is_err());
    }

    #[test]
    fn registered_function_uses_existing_router() {
        let mut router = Router::new();
        router.method("hello", hello).unwrap();

        let identity = ClientIdentity::new("test-client").unwrap();

        let encoded_request = crate::encode_request("hello", br#"["Thomas"]"#).unwrap();

        let response = router.dispatch(&identity, &encoded_request, None, None);

        let (status, body) = crate::decode_response(&response).unwrap();

        assert_eq!(status, crate::STATUS_OK);

        let value: String = serde_json::from_slice(body).unwrap();

        assert_eq!(value, "Hello, Thomas!");
    }

    fn caller(request: Request) -> String {
        format!("{}:{}", request.identity().as_str(), request.method(),)
    }

    fn greet(request: Request, name: String) -> String {
        format!("Hello, {name}! IP: {:?}", request.peer_ip(),)
    }

    #[test]
    fn injects_request_without_wire_arguments() {
        let mut router = Router::new();
        router.method("caller", caller).unwrap();

        let identity = ClientIdentity::new("test-client").unwrap();

        let encoded_request = crate::encode_request("caller", b"null").unwrap();

        let response = router.dispatch(&identity, &encoded_request, None, None);

        let (status, body) = crate::decode_response(&response).unwrap();

        assert_eq!(status, crate::STATUS_OK);

        let value: String = serde_json::from_slice(body).unwrap();

        assert_eq!(value, "test-client:caller");
    }

    #[test]
    fn injects_request_alongside_wire_arguments() {
        let mut router = Router::new();
        router.method("greet", greet).unwrap();

        let identity = ClientIdentity::new("test-client").unwrap();
        let peer: std::net::SocketAddr = "127.0.0.1:54321".parse().unwrap();

        let encoded_request = crate::encode_request("greet", br#"["Thomas"]"#).unwrap();

        let response = router.dispatch(&identity, &encoded_request, Some(peer), None);

        let (status, body) = crate::decode_response(&response).unwrap();

        assert_eq!(status, crate::STATUS_OK);

        let value: String = serde_json::from_slice(body).unwrap();

        assert_eq!(value, "Hello, Thomas! IP: Some(127.0.0.1)",);
    }

    #[test]
    fn injected_request_does_not_replace_wire_arguments() {
        let mut router = Router::new();
        router.method("greet", greet).unwrap();

        let identity = ClientIdentity::new("test-client").unwrap();

        // "greet" still requires one application argument.
        let encoded_request = crate::encode_request("greet", b"null").unwrap();

        let response = router.dispatch(&identity, &encoded_request, None, None);

        let (status, _) = crate::decode_response(&response).unwrap();

        assert_eq!(status, crate::STATUS_HANDLER_FAILED);
    }
}
