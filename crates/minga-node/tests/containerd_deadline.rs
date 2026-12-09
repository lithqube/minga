//! Deadlines on containerd calls (#275), against a daemon that accepts the
//! connection and never answers. Needs no containerd. Time is paused, so the
//! real deadlines pass instantly.

use std::io;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use minga_node::containerd::client::{ClientError, ContainerdClient, TRANSFER_TIMEOUT};
use minga_node::containerd::credentials::Credential;
use minga_node::containerd::image::BlobDescriptor;
use minga_node::{BindPolicy, ContainerdRuntime, Runtime};
use minga_state::types::TaskSpec;
use tokio::time::{timeout, Instant};

/// The bound the issue asks for, with a second of slack.
const WITHIN_30S: Duration = Duration::from_secs(31);

/// A client with default deadlines, on a daemon that never answers.
async fn silent_daemon() -> (tempfile::TempDir, ContainerdClient) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("containerd.sock");
    let listener = tokio::net::UnixListener::bind(&path).unwrap();
    tokio::spawn(async move {
        let mut open = Vec::new();
        while let Ok((stream, _)) = listener.accept().await {
            open.push(stream);
        }
    });
    let client = ContainerdClient::connect(path).await.unwrap();
    (dir, client)
}

fn timed_out_call<T: std::fmt::Debug>(result: Result<T, ClientError>) -> String {
    match result {
        Err(ClientError::Timeout { method, .. }) => method,
        other => panic!("expected a timeout, got {other:?}"),
    }
}

#[tokio::test(start_paused = true)]
async fn unary_call_times_out_within_30s() {
    let (_dir, mut client) = silent_daemon().await;
    let result = timeout(WITHIN_30S, client.get_task("t"))
        .await
        .expect("no answer within 30 s");
    assert!(timed_out_call(result).ends_with("Tasks/Get"));
}

#[tokio::test(start_paused = true)]
async fn content_read_times_out_within_30s() {
    let (_dir, mut client) = silent_daemon().await;
    let descriptor = BlobDescriptor::new(
        "application/vnd.oci.image.manifest.v1+json",
        &format!("sha256:{}", "a".repeat(64)),
        1,
    )
    .unwrap();
    let result = timeout(WITHIN_30S, client.read_content(&descriptor))
        .await
        .expect("no answer within 30 s");
    assert!(timed_out_call(result).ends_with("Content/Read"));
}

#[tokio::test(start_paused = true)]
async fn credential_stream_setup_times_out_within_30s() {
    let (_dir, client) = silent_daemon().await;
    let credential = Credential::new("user", "placeholder");
    let pull = client.pull_image(
        "registry.invalid/app:1",
        "overlayfs",
        Some(("registry.invalid", &credential)),
    );
    let result = timeout(WITHIN_30S, pull)
        .await
        .expect("no answer within 30 s");
    assert!(timed_out_call(result).ends_with("Streaming/Stream"));
}

#[tokio::test(start_paused = true)]
async fn transfer_keeps_its_longer_deadline() {
    let (_dir, client) = silent_daemon().await;
    let started = Instant::now();
    let result = client
        .pull_image("registry.invalid/app:1", "overlayfs", None)
        .await;
    assert!(timed_out_call(result).ends_with("Transfer/Transfer"));
    assert!(started.elapsed() >= TRANSFER_TIMEOUT);
}

#[tokio::test(start_paused = true)]
async fn a_hung_call_does_not_hold_up_another_tasks_call() {
    let (_dir, client) = silent_daemon().await;
    let runtime = ContainerdRuntime::with_client(client);
    // One after the other these take 60 s.
    let both = async { tokio::join!(runtime.kill("stuck"), runtime.state("other")) };
    let (killed, state) = timeout(WITHIN_30S, both)
        .await
        .expect("the second call waited for the first");
    assert!(killed.is_err());
    // The silent daemon times the read out: a transient error, not "gone".
    assert!(
        state.is_err(),
        "a timed-out state read must be an error, not a gone state: {state:?}"
    );
}

#[tokio::test(start_paused = true)]
async fn a_refused_bind_stops_a_start_before_any_containerd_call() {
    let (_dir, client) = silent_daemon().await;
    let runtime =
        ContainerdRuntime::with_client(client).with_bind_policy(BindPolicy::new("acme", None));
    let spec = TaskSpec {
        image: "registry.invalid/app:1".into(),
        mounts: vec![minga_state::types::ServiceMount {
            kind: minga_state::types::MountKind::Bind,
            source: "/etc".into(),
            target: "/s".into(),
            read_only: true,
        }],
        ..Default::default()
    };
    assert!(runtime.check_mounts(&spec).is_err());
    // The daemon never answers, so any call to it would time out instead.
    let error = runtime.start(&"t".to_string(), &spec).await.unwrap_err();
    assert!(
        error.to_string().contains("bind mount source `/etc`"),
        "{error}"
    );
}

#[derive(Clone, Default)]
struct Captured(Arc<Mutex<Vec<u8>>>);

impl io::Write for Captured {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[tokio::test(start_paused = true)]
async fn timeouts_are_logged_with_the_call_and_the_task() {
    let logs = Captured::default();
    let writer = logs.clone();
    let subscriber = tracing_subscriber::fmt()
        .with_ansi(false)
        .with_writer(move || writer.clone())
        .finish();
    // Global, not thread-scoped: the other tests here reach the same log call
    // sites with no subscriber, and tracing may then cache them as disabled.
    tracing::subscriber::set_global_default(subscriber).unwrap();
    let (_dir, client) = silent_daemon().await;
    let runtime = ContainerdRuntime::with_client(client);

    // `start` first reads the image, a call that is not given the task ID.
    let spec = TaskSpec {
        image: "registry.invalid/app:1".into(),
        ..Default::default()
    };
    runtime
        .start(&"task-starting".to_string(), &spec)
        .await
        .expect_err("start cannot succeed");
    runtime
        .stop("task-stopping")
        .await
        .expect_err("stop cannot succeed");

    let logs = String::from_utf8(logs.0.lock().unwrap().clone()).unwrap();
    for (call, task) in [
        ("Images/Get", "task-starting"),
        ("Tasks/Kill", "task-stopping"),
        ("Tasks/Delete", "task-stopping"),
    ] {
        assert!(
            logs.lines().any(|line| {
                line.contains("containerd call timed out")
                    && line.contains(call)
                    && line.contains(task)
            }),
            "no timeout log for {call} of {task}:\n{logs}"
        );
    }
}

/// A daemon that answers the calls an exec makes, except Start.
mod exec_daemon {
    use super::*;
    use minga_node::containerd::proto::{Container, GetContainerResponse};
    use tonic::codegen::{http, BoxFuture, Service};
    use tonic::server::{Grpc, NamedService, UnaryService};

    /// The method name of each call received, in order.
    pub type Calls = Arc<Mutex<Vec<String>>>;

    /// Answers with the value, or never when there is none.
    struct Reply<T>(Option<T>);

    impl<T: Send + 'static> UnaryService<()> for Reply<T> {
        type Response = T;
        type Future = BoxFuture<tonic::Response<T>, tonic::Status>;

        fn call(&mut self, _: tonic::Request<()>) -> Self::Future {
            let reply = self.0.take();
            Box::pin(async move {
                match reply {
                    Some(reply) => Ok(tonic::Response::new(reply)),
                    None => std::future::pending().await,
                }
            })
        }
    }

    /// One gRPC service; `TASKS` picks Tasks over Containers.
    #[derive(Clone)]
    struct Fake<const TASKS: bool>(Calls);

    impl<const TASKS: bool> NamedService for Fake<TASKS> {
        const NAME: &'static str = if TASKS {
            "containerd.services.tasks.v1.Tasks"
        } else {
            "containerd.services.containers.v1.Containers"
        };
    }

    impl<const TASKS: bool> Service<http::Request<tonic::body::BoxBody>> for Fake<TASKS> {
        type Response = http::Response<tonic::body::BoxBody>;
        type Error = std::convert::Infallible;
        type Future = BoxFuture<Self::Response, Self::Error>;

        fn poll_ready(
            &mut self,
            _: &mut std::task::Context<'_>,
        ) -> std::task::Poll<Result<(), Self::Error>> {
            std::task::Poll::Ready(Ok(()))
        }

        fn call(&mut self, request: http::Request<tonic::body::BoxBody>) -> Self::Future {
            let method = request.uri().path().rsplit('/').next().unwrap().to_owned();
            self.0.lock().unwrap().push(method.clone());
            Box::pin(async move {
                if TASKS {
                    let reply = (method != "Start").then_some(());
                    let codec = tonic::codec::ProstCodec::<(), ()>::default();
                    Ok(Grpc::new(codec).unary(Reply(reply), request).await)
                } else {
                    let spec = prost_types::Any {
                        type_url: String::new(),
                        value: br#"{"process":{}}"#.to_vec(),
                    };
                    let reply = GetContainerResponse {
                        container: Some(Container {
                            spec: Some(spec),
                            ..Default::default()
                        }),
                    };
                    let codec = tonic::codec::ProstCodec::<GetContainerResponse, ()>::default();
                    Ok(Grpc::new(codec).unary(Reply(Some(reply)), request).await)
                }
            })
        }
    }

    pub async fn serve() -> (tempfile::TempDir, ContainerdClient, Calls) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("containerd.sock");
        let listener = tokio::net::UnixListener::bind(&path).unwrap();
        let incoming = futures::stream::unfold(listener, |listener| async move {
            let accepted = listener.accept().await.map(|(stream, _)| stream);
            Some((accepted, listener))
        });
        let calls = Calls::default();
        let server = tonic::transport::Server::builder()
            .add_service(Fake::<false>(calls.clone()))
            .add_service(Fake::<true>(calls.clone()));
        tokio::spawn(server.serve_with_incoming(incoming));
        let client = ContainerdClient::connect(path).await.unwrap();
        (dir, client, calls)
    }
}

// Real time: a paused clock runs ahead while a reply is still on the socket.
#[tokio::test]
async fn an_exec_whose_start_times_out_is_killed_and_deleted() {
    let (_dir, client, calls) = exec_daemon::serve().await;
    let runtime = ContainerdRuntime::with_client(client.with_call_timeout(Duration::from_secs(1)));
    let result = timeout(
        Duration::from_secs(10),
        runtime.exec("t", &["true".to_string()], Duration::from_secs(5)),
    )
    .await
    .expect("exec did not return");
    assert!(result.unwrap_err().to_string().contains("Tasks/Start"));
    assert_eq!(
        *calls.lock().unwrap(),
        ["Get", "Exec", "Start", "Kill", "DeleteProcess"]
    );
}
