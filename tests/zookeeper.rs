use std::collections::HashMap;
use std::fmt::Write as _;
use std::io::BufRead;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::pin::{pin, Pin};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use std::{fs, future};

use assert_matches::assert_matches;
use assertor::*;
use async_io::Timer;
use async_net::{TcpListener, TcpStream};
use asyncs::select;
use asyncs::task::TaskHandle;
use bytes::{Buf, BufMut};
use futures::future::try_join_all;
use futures::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use futures::prelude::*;
use ignore_result::Ignore;
use pretty_assertions::assert_eq;
use rand::distr::StandardUniform;
use rand::Rng;
use rcgen::{Certificate, CertificateParams, Issuer, KeyPair};
use rstest::rstest;
#[allow(unused_imports)]
use tempfile::{tempdir, TempDir};
use testcontainers::core::{Healthcheck, Mount, WaitFor};
use testcontainers::runners::SyncRunner;
use testcontainers::{Container, ContainerRequest, GenericImage, ImageExt};
use zookeeper_client as zk;

static ZK_IMAGE_TAG: &str = "3.9.0";
static PERSISTENT_OPEN: &zk::CreateOptions<'static> = &zk::CreateMode::Persistent.with_acls(zk::Acls::anyone_all());
static CONTAINER_OPEN: &zk::CreateOptions<'static> = &zk::CreateMode::Container.with_acls(zk::Acls::anyone_all());

#[allow(dead_code)]
fn env_toggle(name: &str) -> bool {
    match std::env::var(name) {
        Ok(v) if v == "true" => true,
        Ok(v) if v == "false" => false,
        _ => rand::random(),
    }
}

fn random_data() -> Vec<u8> {
    let rng = rand::rng();
    rng.sample_iter(StandardUniform).take(32).collect()
}

fn zookeeper_image<'a>(options: ContainerOptions<'a>) -> ContainerRequest<GenericImage> {
    let mut properties = options.properties;
    properties.insert(0, "-Dzookeeper.DigestAuthenticationProvider.superDigest=super:D/InIHSb7yEEbrWz8b9l71RjZJU=");
    properties.insert(0, "-Dzookeeper.enableEagerACLCheck=true");
    let server_jvmflags = properties.join(" ");
    let client_jvmflags = options.healthcheck.join(" ");
    let healthcheck =
        Healthcheck::cmd_shell("./bin/zkServer.sh status").with_interval(Duration::from_secs(2)).with_retries(60);
    let mut image = GenericImage::new("zookeeper", options.tag)
        .with_env_var("SERVER_JVMFLAGS", server_jvmflags)
        .with_env_var("CLIENT_JVMFLAGS", client_jvmflags)
        .with_ready_conditions(vec![WaitFor::healthcheck()])
        .with_health_check(healthcheck);
    for (dest, source) in options.volumes {
        image = image.with_mount(Mount::bind_mount(source.to_str().unwrap(), dest));
    }
    if let Some(network) = options.network.as_ref() {
        image = image.with_network(*network);
    }
    image
}

async fn example() {
    let cluster = Cluster::new().await;
    let client = cluster.client(None).await;

    let path = "/abc";
    let data = "path_data".as_bytes().to_vec();
    let child_path = "/abc/efg";
    let child_data = "child_path_data".as_bytes().to_vec();

    let (_, stat_watcher) = client.check_and_watch_stat(path).await.unwrap();

    let (stat, _) = client.create(path, &data, PERSISTENT_OPEN).await.unwrap();
    assert_eq!((data.clone(), stat), client.get_data(path).await.unwrap());

    let event = stat_watcher.changed().await;
    assert_eq!(event.event_type, zk::EventType::NodeCreated);
    assert_eq!(event.path, path);

    let mut multi_reader = client.new_multi_reader();
    multi_reader.add_get_data(path).unwrap();
    multi_reader.add_get_children("/").unwrap();
    let mut results = multi_reader.commit().await.unwrap();
    assert_eq!(results.len(), 2);
    assert_matches!(results.remove(0), zk::MultiReadResult::Data { data: got_data, stat: got_stat } => {
        assert_eq!(got_data, data);
        assert_eq!(got_stat, stat);
    });
    assert_matches!(results.remove(0), zk::MultiReadResult::Children { children } => {
        assert_that!(children).contains("abc".to_string());
    });

    let path_client = client.clone().chroot(path).unwrap();
    assert_eq!((data.clone(), stat), path_client.get_data("/").await.unwrap());

    let (_, _, child_watcher) = client.get_and_watch_children(path).await.unwrap();

    let (child_stat, _) = client.create(child_path, &child_data, PERSISTENT_OPEN).await.unwrap();

    let child_event = child_watcher.changed().await;
    assert_eq!(child_event.event_type, zk::EventType::NodeChildrenChanged);
    assert_eq!(child_event.path, path);

    let relative_child_path = child_path.strip_prefix(path).unwrap();
    assert_eq!((child_data.clone(), child_stat), path_client.get_data(relative_child_path).await.unwrap());

    multi_reader.add_get_children(path).unwrap();
    multi_reader.add_get_data(child_path).unwrap();
    let mut results = multi_reader.commit().await.unwrap();
    assert_eq!(results.len(), 2);
    assert_matches!(results.remove(0), zk::MultiReadResult::Children { children } => {
        assert_eq!(children, vec!["efg"]);
    });
    assert_matches!(results.remove(0), zk::MultiReadResult::Data { data, stat } => {
        assert_eq!(data, child_data);
        assert_eq!(stat, child_stat);
    });

    let (_, _, event_watcher) = client.get_and_watch_data("/").await.unwrap();
    drop(client);
    drop(path_client);

    let session_event = event_watcher.changed().await;
    assert_eq!(session_event.event_type, zk::EventType::Session);
    assert_eq!(session_event.session_state, zk::SessionState::Closed);
}

#[asyncs::test]
#[test_log::test]
async fn test_example() {
    asyncs::spawn(async move { example().await }).await.unwrap()
}

async fn connect(cluster: &Cluster, chroot: &str) -> zk::Client {
    let client = cluster.client(None).await;
    if chroot.len() <= 1 {
        return client;
    }
    let mut i = 1;
    while i <= chroot.len() {
        let j = match chroot[i..].find('/') {
            Some(j) => j + i,
            None => chroot.len(),
        };
        let path = &chroot[..j];
        match client.create(path, Default::default(), PERSISTENT_OPEN).await {
            Ok(_) | Err(zk::Error::NodeExists) => {},
            Err(err) => panic!("{err}"),
        }
        i = j + 1;
    }
    client.chroot(chroot).unwrap()
}

#[asyncs::test]
#[test_log::test]
async fn test_connect_nohosts() {
    assert_that!(zk::Client::connector()
        .with_session_timeout(Duration::from_secs(24 * 3600))
        .with_fail_eagerly()
        .connect("127.0.0.1:100,127.0.0.1:101")
        .await
        .unwrap_err())
    .is_equal_to(zk::Error::NoHosts);
}

#[asyncs::test]
#[test_log::test]
async fn test_connect_timeout() {
    assert_that!(zk::Client::connector()
        .with_session_timeout(Duration::from_secs(1))
        .connect("127.0.0.1:100,127.0.0.1:101")
        .await
        .unwrap_err())
    .is_equal_to(zk::Error::Timeout);
}

#[asyncs::test]
#[test_log::test]
async fn test_connect_session_expired() {
    let cluster = Cluster::new().await;
    let client = cluster.custom_client(None, |connector| connector.with_detached()).await.unwrap();
    let timeout = client.session_timeout();
    let session = client.into_session();

    Timer::after(timeout * 2).await;

    assert_that!(cluster.custom_client(None, |connector| connector.with_session(session)).await.unwrap_err())
        .is_equal_to(zk::Error::SessionExpired);
}

#[rstest]
#[case::max(Duration::MAX)]
#[case::days_30(Duration::from_secs(30 * 24 * 3600))]
#[asyncs::test]
#[test_log::test]
async fn test_connect_session_timeout_too_large(#[case] timeout: Duration) {
    assert_that!(zk::Client::connector()
        .with_session_timeout(timeout)
        .with_fail_eagerly()
        .connect("127.0.0.1:100")
        .await
        .unwrap_err())
    .is_equal_to(zk::Error::BadArguments(&"session timeout must not exceed i32::MAX milliseconds"));
}

/// Reads a `ConnectRequest` and returns its session timeout and session id.
async fn read_connect_request(stream: &mut TcpStream) -> (i32, i64) {
    let packet = PortForwarder::read_packet(stream).await.unwrap();
    let mut buf = &packet[12..];
    (buf.get_i32(), buf.get_i64())
}

async fn write_connect_response(stream: &mut TcpStream, timeout: i32, session_id: i64) {
    let mut packet = vec![];
    packet.put_i32(0);
    packet.put_i32(timeout);
    packet.put_i64(session_id);
    packet.put_i32(16);
    packet.put_slice(&[1; 16]);
    packet.put_u8(0);
    PortForwarder::write_packet(stream, &packet).await.unwrap();
}

/// Replies the ping that client sends right after session established.
async fn reply_ping(stream: &mut TcpStream) {
    let packet = PortForwarder::read_packet(stream).await.unwrap();
    assert_that!((&packet[..]).get_i32()).is_equal_to(-2);
    let mut reply = vec![];
    reply.put_i32(-2);
    reply.put_i64(0);
    reply.put_i32(0);
    PortForwarder::write_packet(stream, &reply).await.unwrap();
}

#[asyncs::test]
#[test_log::test]
async fn test_connect_session_timeout_renegotiated() {
    let listener = TcpListener::bind(("127.0.0.1", 0u16)).await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let connecting = asyncs::spawn(async move {
        zk::Client::connector().with_session_timeout(Duration::from_secs(10)).connect(&addr).await
    });

    // This server clamps session timeout to its maxSessionTimeout.
    let (mut stream, _) = listener.accept().await.unwrap();
    assert_that!(read_connect_request(&mut stream).await).is_equal_to((10000, 0));
    write_connect_response(&mut stream, 4000, 1).await;
    reply_ping(&mut stream).await;
    let client = connecting.await.unwrap().unwrap();
    assert_that!(client.session_timeout()).is_equal_to(Duration::from_secs(4));

    // Next server grants the requested session timeout.
    drop(stream);
    let (mut stream, _) = listener.accept().await.unwrap();
    assert_that!(read_connect_request(&mut stream).await).is_equal_to((10000, 1));
    write_connect_response(&mut stream, 10000, 1).await;
    reply_ping(&mut stream).await;
    client.state_watcher().wait(zk::SessionState::SyncConnected, None).await;
    assert_that!(client.session_timeout()).is_equal_to(Duration::from_secs(10));
}

#[rstest]
#[case::zero(0)]
#[case::negative(-1)]
#[asyncs::test]
#[test_log::test]
async fn test_connect_session_expired_on_nonpositive_timeout(#[case] timeout: i32) {
    let listener = TcpListener::bind(("127.0.0.1", 0u16)).await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let connecting = asyncs::spawn(async move {
        zk::Client::connector().with_session_timeout(Duration::from_secs(4)).connect(&addr).await
    });
    let (mut stream, _) = listener.accept().await.unwrap();
    read_connect_request(&mut stream).await;
    write_connect_response(&mut stream, timeout, 1).await;
    assert_that!(connecting.await.unwrap().unwrap_err()).is_equal_to(zk::Error::SessionExpired);
}

#[derive(Copy, Clone)]
enum Encryption {
    Raw,
    #[cfg(feature = "tls")]
    Tls,
}

#[allow(dead_code)]
struct Tls {
    _dir: Arc<TempDir>,
    _ca_cert: Certificate,
    ca_cert_pem: String,
    ca_cert_file: PathBuf,

    server_identity_file: PathBuf,

    client_cert_pem: String,
    client_cert_key: String,
    client_identity_file: PathBuf,

    client_x_cert_pem: String,
    client_x_cert_key: String,

    hostname_verification: bool,
}

#[cfg(feature = "tls")]
impl Tls {
    fn new(dir: Arc<TempDir>) -> Self {
        let hostname_verification = env_toggle("ZK_TLS_HOSTNAME_VERIFICATION");

        let (ca_issuer, ca_cert) = generate_ca_cert();
        let ca_cert_pem = ca_cert.pem();
        let ca_cert_file = dir.path().join("ca.cert.pem");
        fs::write(&ca_cert_file, &ca_cert_pem).unwrap();

        let (server_cert, server_key) = generate_server_cert(hostname_verification, &ca_issuer);

        // ZooKeeper needs a keystore with both key and signed cert.
        let server_pem = server_key.serialize_pem() + &server_cert.pem();

        let server_pem_file = dir.path().join("server.pem");
        fs::write(&server_pem_file, &server_pem).unwrap();

        let (client_cert, client_key) = generate_client_cert("client", &ca_issuer);
        let client_cert_pem = client_cert.pem();
        let client_key_pem = client_key.serialize_pem();
        let client_pem = client_key_pem.clone() + &client_cert_pem;

        let client_pem_file = dir.path().join("client.pem");
        fs::write(&client_pem_file, &client_pem).unwrap();

        let (client_x_cert, client_x_key) = generate_client_cert("client_x", &ca_issuer);

        Self {
            _dir: dir,
            _ca_cert: ca_cert,
            ca_cert_pem,
            ca_cert_file,
            server_identity_file: server_pem_file,
            client_cert_pem,
            client_cert_key: client_key_pem,
            client_identity_file: client_pem_file,
            client_x_cert_pem: client_x_cert.pem(),
            client_x_cert_key: client_x_key.serialize_pem(),
            hostname_verification,
        }
    }

    fn options(&self) -> zk::TlsOptions {
        let mut options = zk::TlsOptions::default()
            .with_pem_ca(&self.ca_cert_pem)
            .unwrap()
            .with_pem_identity(&self.client_cert_pem, &self.client_cert_key)
            .unwrap();
        if !self.hostname_verification {
            options = unsafe { options.with_no_hostname_verification() };
        }
        options
    }

    fn options_x(&self) -> zk::TlsOptions {
        let certs = zk::TlsCerts::builder()
            .with_ca(zk::TlsCa::from_pem(&self.ca_cert_pem).unwrap())
            .with_identity(zk::TlsIdentity::from_pem(&self.client_x_cert_pem, &self.client_x_cert_key).unwrap())
            .build()
            .unwrap();
        self.options().with_certs(zk::TlsDynamicCerts::new(certs))
    }
}

struct Cluster {
    #[cfg(feature = "tls")]
    tls: Option<Tls>,
    containers: Vec<(u32, Container<GenericImage>)>,
    dir: LazyTempDir,
}

unsafe impl Send for Cluster {}
unsafe impl Sync for Cluster {}

struct ContainerOptions<'a> {
    tag: &'a str,
    volumes: HashMap<&'a str, &'a Path>,
    properties: Vec<&'a str>,
    healthcheck: Vec<&'a str>,
    network: Option<&'a str>,
}

impl Default for ContainerOptions<'_> {
    fn default() -> Self {
        Self { tag: ZK_IMAGE_TAG, volumes: HashMap::new(), properties: vec![], healthcheck: vec![], network: None }
    }
}

impl<'a> From<ClusterOptions<'a>> for ContainerOptions<'a> {
    fn from(options: ClusterOptions<'a>) -> Self {
        Self {
            tag: options.tag,
            volumes: Default::default(),
            properties: options.properties,
            healthcheck: Default::default(),
            network: None,
        }
    }
}

struct ClusterOptions<'a> {
    tag: &'a str,
    network: Option<&'a str>,
    volumes: HashMap<&'a str, &'a str>,
    properties: Vec<&'a str>,
    configs: Vec<&'a str>,
    servers: Vec<(u32, &'a [&'a str])>,
}

impl ClusterOptions<'_> {
    fn is_standalone(&self) -> bool {
        self.servers.len() <= 1
    }

    fn servers(&self) -> Vec<(u32, String)> {
        let mut lines = String::new();
        for config in self.configs.iter() {
            writeln!(&mut lines, "{config}").unwrap();
        }
        let mut servers = vec![];
        for server in self.servers.iter() {
            let mut lines = lines.clone();
            lines += "initLimit=5\n";
            lines += "syncLimit=2\n";
            writeln!(&mut lines, "{}", server.1.join("\n")).unwrap();
            servers.push((server.0, lines));
        }
        if servers.is_empty() {
            return vec![(1, lines)];
        }
        servers
    }
}

impl Default for ClusterOptions<'_> {
    fn default() -> Self {
        Self {
            tag: ZK_IMAGE_TAG,
            network: None,
            volumes: Default::default(),
            properties: vec![],
            configs: vec![],
            servers: vec![],
        }
    }
}

struct LazyTempDir {
    dir: Option<Arc<TempDir>>,
}

impl LazyTempDir {
    fn new() -> Self {
        Self { dir: None }
    }

    fn tempdir(&mut self) -> &Arc<TempDir> {
        self.dir.get_or_insert_with(|| Arc::new(tempdir().unwrap()))
    }
}

impl Cluster {
    pub async fn new() -> Self {
        Self::with_options(Default::default(), None).await
    }

    pub async fn with_properties(properties: Vec<&'_ str>) -> Self {
        Self::with_options(ClusterOptions { properties, ..Default::default() }, None).await
    }

    pub async fn with_options(options: ClusterOptions<'_>, encryption: Option<Encryption>) -> Self {
        let encryption = encryption.unwrap_or_else(|| {
            #[cfg(feature = "tls")]
            return if env_toggle("ZK_TEST_TLS") { Encryption::Tls } else { Encryption::Raw };
            #[cfg(not(feature = "tls"))]
            Encryption::Raw
        });
        let mut cluster = match encryption {
            #[cfg(not(feature = "tls"))]
            Encryption::Raw => {
                println!("starting plaintext zookeeper server {} ...", options.tag);
                Self { containers: vec![], dir: LazyTempDir::new() }
            },
            #[cfg(feature = "tls")]
            Encryption::Raw => {
                println!("starting plaintext zookeeper server {} ...", options.tag);
                Self { tls: None, containers: vec![], dir: LazyTempDir::new() }
            },
            #[cfg(feature = "tls")]
            Encryption::Tls => {
                let mut dir = LazyTempDir::new();
                let tls = Tls::new(dir.tempdir().clone());
                println!(
                    "starting tls zookeeper server {} {} hostname verification ...",
                    options.tag,
                    if tls.hostname_verification { "with" } else { "without" }
                );
                Self { tls: Some(tls), containers: vec![], dir }
            },
        };
        cluster.boot(options).await;
        cluster
    }

    pub async fn boot(&mut self, options: ClusterOptions<'_>) {
        let standalone = options.is_standalone();
        let mut tasks = vec![];
        for (id, mut configs) in options.servers() {
            #[allow(unused_mut)]
            let mut container_options = ContainerOptions {
                tag: options.tag,
                properties: options.properties.clone(),
                network: options.network,
                ..Default::default()
            };
            #[cfg(feature = "tls")]
            let tls = self.tls.is_some();
            #[cfg(not(feature = "tls"))]
            let tls = false;

            match tls {
                false => {
                    if standalone && !configs.is_empty() {
                        configs += "clientPort=2181\n";
                        configs += "initLimit=5\n";
                        configs += "syncLimit=2\n";
                    }
                },
                #[cfg(not(feature = "tls"))]
                true => {},
                #[cfg(feature = "tls")]
                true => {
                    let tls = self.tls.as_ref().unwrap();
                    configs += r"
ssl.clientAuth=need
ssl.keyStore.location=/certs/server.pem
ssl.trustStore.location=/certs/ca.cert.pem
serverCnxnFactory=org.apache.zookeeper.server.NettyServerCnxnFactory
";

                    if standalone {
                        configs += "secureClientPort=2181\n";
                    }
                    container_options.volumes = HashMap::from([
                        ("/certs/client.pem", tls.client_identity_file.as_path()),
                        ("/certs/server.pem", tls.server_identity_file.as_path()),
                        ("/certs/ca.cert.pem", tls.ca_cert_file.as_path()),
                    ]);
                    container_options.healthcheck = vec![
                        "-Dzookeeper.clientCnxnSocket=org.apache.zookeeper.ClientCnxnSocketNetty",
                        "-Dzookeeper.ssl.trustStore.location=/certs/ca.cert.pem",
                        "-Dzookeeper.ssl.keyStore.location=/certs/client.pem",
                        "-Dzookeeper.client.secure=true",
                    ];
                },
            };

            let mut image = zookeeper_image(container_options);

            for (path, content) in options.volumes.iter() {
                let file_path = self.dir.tempdir().path().join(Path::new(path).strip_prefix("/").unwrap());
                let parent_path = file_path.parent().unwrap();
                fs::create_dir_all(parent_path).unwrap();
                fs::write(&file_path, content).unwrap();
                image = image.with_mount(Mount::bind_mount(file_path.to_str().unwrap(), *path));
            }

            if !configs.is_empty() {
                configs += "dataDir=/data\n";
                let cfg_path = self.dir.tempdir().path().join(format!("zoo{id}.cfg"));
                fs::write(&cfg_path, &configs).unwrap();
                image = image.with_mount(Mount::bind_mount(cfg_path.to_str().unwrap(), "/conf/zoo.cfg"));
            }

            if standalone {
                #[allow(clippy::missing_transmute_annotations)]
                self.containers.push((1, image.start().unwrap()));
                return;
            }

            let data_dir = self.dir.tempdir().path().join(format!("zoo{id}.data"));
            std::fs::create_dir_all(data_dir.as_path()).unwrap();
            fs::write(data_dir.as_path().join("myid"), format!("{id}\n")).unwrap();
            image = image.with_mount(Mount::bind_mount(data_dir.to_str().unwrap(), "/data"));
            // image = image.with_env_var(("ZOO_MY_ID", id.to_string()));

            tasks.push((id, blocking::unblock(move || image.start().unwrap())));
        }
        for task in tasks {
            let id = task.0;
            let container = task.1.await;
            self.containers.push((id, container));
        }
    }

    pub fn stop(&self) {
        self.containers.iter().for_each(|c| c.1.stop().ignore());
    }

    pub fn by_id(&self, id: u32) -> &Container<GenericImage> {
        self.containers.iter().find_map(|c| if c.0 == id { Some(&c.1) } else { None }).expect("container")
    }

    #[allow(dead_code)]
    pub fn logs(&self, id: u32) -> Box<dyn BufRead + Send> {
        let container = self.by_id(id);
        container.stdout(true)
    }

    fn url(&self, chroot: Option<&str>) -> (String, bool) {
        #[cfg(feature = "tls")]
        let tls = self.tls.is_some();
        #[cfg(not(feature = "tls"))]
        let tls = false;
        #[cfg(feature = "tls")]
        let secure = rand::random();
        #[cfg(not(feature = "tls"))]
        let secure = false;
        let endpoints: Vec<_> = self
            .containers
            .iter()
            .map(|c| {
                let explicit = rand::random();
                let protocol = match (tls, secure, explicit) {
                    (true, false, _) | (true, _, true) => "tcp+tls://",
                    (false, true, _) | (false, _, true) => "tcp://",
                    (_, _, _) => "",
                };
                format!("{}127.0.0.1:{}", protocol, c.1.get_host_port_ipv4(2181).unwrap())
            })
            .collect();
        (endpoints.join(",") + chroot.unwrap_or(""), secure)
    }

    #[cfg(not(feature = "tls"))]
    pub fn connector(&self) -> zk::Connector {
        zk::Client::connector()
    }

    #[cfg(feature = "tls")]
    pub fn connector(&self) -> zk::Connector {
        let connector = zk::Client::connector();
        let Some(tls) = self.tls.as_ref() else {
            return connector;
        };
        connector.with_tls(tls.options())
    }

    pub async fn client(&self, chroot: Option<&str>) -> zk::Client {
        self.custom_client(chroot, |connector| connector).await.unwrap()
    }

    #[cfg(feature = "tls")]
    pub async fn client_x(&self, chroot: Option<&str>) -> zk::Client {
        self.custom_client(chroot, |connector| match self.tls.as_ref().map(Tls::options_x) {
            None => connector,
            Some(options) => connector.with_tls(options),
        })
        .await
        .unwrap()
    }

    pub async fn custom_client(
        &self,
        chroot: Option<&str>,
        custom: impl FnOnce(zk::Connector) -> zk::Connector,
    ) -> Result<zk::Client, zk::Error> {
        let connector = custom(self.connector());
        let (url, secure) = self.url(chroot);
        match secure {
            #[cfg(feature = "tls")]
            true => connector.secure_connect(&url).await,
            #[cfg(not(feature = "tls"))]
            true => unreachable!("no tls support"),
            false => connector.connect(&url).await,
        }
    }
}

#[rstest]
#[case::no_chroot("/")]
#[case::chroot_x("/x")]
#[case::chroot_x_y("/x/y")]
#[asyncs::test]
#[test_log::test]
async fn test_multi(#[case] chroot: &str) {
    let cluster = Cluster::new().await;
    let client = connect(&cluster, chroot).await;

    let mut writer = client.new_multi_writer();
    assert_that!(writer.commit().await.unwrap()).is_empty();

    writer.add_set_data("/a", &random_data(), None).unwrap();
    writer.abort();
    assert_that!(writer.commit().await.unwrap()).is_empty();

    writer.add_create("/a", "/a.0".as_bytes(), PERSISTENT_OPEN).unwrap();
    let mut results = writer.commit().await.unwrap();
    assert_matches!(results.remove(0), zk::MultiWriteResult::Create { path, stat } => {
        assert_eq!(path, "/a");
        assert_that!(stat.is_invalid()).is_false();
    });
    assert_that!(results).is_empty();
    assert_that!(writer.commit().await.unwrap()).is_empty();

    let (data, a_stat) = client.get_data("/a").await.unwrap();
    assert_eq!(data, "/a.0".as_bytes());

    writer.add_check_version("/a", a_stat.version + 1).unwrap();
    writer.add_set_data("/a", &random_data(), None).unwrap();
    writer.add_create("/a", &random_data(), PERSISTENT_OPEN).unwrap();
    assert_eq!(writer.commit().await.unwrap_err(), zk::MultiWriteError::OperationFailed {
        index: 0,
        source: zk::Error::BadVersion
    });

    writer.add_set_data("/a", &random_data(), None).unwrap();
    writer.add_check_version("/a", a_stat.version + 1).unwrap();
    writer.add_create("/a", &random_data(), PERSISTENT_OPEN).unwrap();
    assert_eq!(writer.commit().await.unwrap_err(), zk::MultiWriteError::OperationFailed {
        index: 2,
        source: zk::Error::NodeExists
    });

    writer.add_set_data("/a", "/a.1".as_bytes(), None).unwrap();
    writer.add_check_version("/a", a_stat.version + 1).unwrap();
    writer.add_set_data("/a", "/a.2".as_bytes(), None).unwrap();
    writer.add_check_version("/a", a_stat.version + 2).unwrap();
    writer.add_create("/a/b", "/a/b.0".as_bytes(), PERSISTENT_OPEN).unwrap();
    let mut results = writer.commit().await.unwrap();
    assert_matches!(results.remove(0), zk::MultiWriteResult::SetData { stat } => {
        assert_that!(stat.czxid).is_equal_to(a_stat.czxid);
        assert_that!(stat.mzxid).is_greater_than(a_stat.mzxid);
        assert_that!(stat.version).is_equal_to(a_stat.version + 1);
    });
    assert_matches!(results.remove(0), zk::MultiWriteResult::Check);
    assert_matches!(results.remove(0), zk::MultiWriteResult::SetData { stat } => {
        assert_that!(stat.czxid).is_equal_to(a_stat.czxid);
        assert_that!(stat.mzxid).is_greater_than(a_stat.mzxid);
        assert_that!(stat.version).is_equal_to(a_stat.version + 2);
    });
    assert_matches!(results.remove(0), zk::MultiWriteResult::Check);
    assert_matches!(results.remove(0), zk::MultiWriteResult::Create { path, stat } => {
        assert_eq!(path, "/a/b");
        assert_that!(stat.is_invalid()).is_false();
    });
    assert_that!(results).is_empty();

    let (_, a_stat) = client.get_data("/a").await.unwrap();
    let (_, b_stat) = client.get_data("/a/b").await.unwrap();

    let mut reader = client.new_multi_reader();
    assert_that!(reader.commit().await.unwrap()).is_empty();

    reader.add_get_data("/a").unwrap();
    reader.abort();
    assert_that!(reader.commit().await.unwrap()).is_empty();

    reader.add_get_data("/a").unwrap();
    reader.add_get_data("/a/b").unwrap();
    reader.add_get_data("/a/c").unwrap();
    reader.add_get_children("/a").unwrap();
    reader.add_get_children("/a/b").unwrap();
    reader.add_get_children("/a/c").unwrap();
    let mut results = reader.commit().await.unwrap();
    assert_that!(reader.commit().await.unwrap()).is_empty();
    assert_matches!(results.remove(0), zk::MultiReadResult::Data { data, stat } => {
        assert_eq!(data, "/a.2".as_bytes());
        assert_eq!(stat, a_stat);
    });
    assert_matches!(results.remove(0), zk::MultiReadResult::Data { data, stat } => {
        assert_eq!(data, "/a/b.0".as_bytes());
        assert_eq!(stat, b_stat);
    });
    assert_matches!(results.remove(0), zk::MultiReadResult::Error { err: zk::Error::NoNode });
    assert_matches!(results.remove(0), zk::MultiReadResult::Children { children } => {
        assert_eq!(children, vec!["b".to_string()]);
    });
    assert_matches!(results.remove(0), zk::MultiReadResult::Children { children } => {
        assert_that!(children).is_empty();
    });
    assert_matches!(results.remove(0), zk::MultiReadResult::Error { err: zk::Error::NoNode });
    assert_that!(results).is_empty();
}

#[asyncs::test]
#[test_log::test]
async fn test_multi_async_order() {
    let cluster = Cluster::new().await;
    let client = cluster.client(None).await;

    client.create("/a", "a0".as_bytes(), PERSISTENT_OPEN).await.unwrap();

    let mut writer = client.new_multi_writer();
    writer.add_set_data("/a", "a1".as_bytes(), None).unwrap();
    let write = writer.commit();

    let mut reader = client.new_multi_reader();
    reader.add_get_data("/a").unwrap();
    let mut results = reader.commit().await.unwrap();
    let zk::MultiReadResult::Data { data, stat } = results.remove(0) else { panic!("expect get data result") };

    let mut write_results = write.await.unwrap();
    let zk::MultiWriteResult::SetData { stat: set_stat } = write_results.remove(0) else {
        panic!("expect set data result")
    };

    assert_that!(data).is_equal_to("a1".as_bytes().to_owned());
    assert_that!(stat).is_equal_to(set_stat);
}

#[derive(Clone, PartialEq, Eq)]
enum ForwardCommand {
    DisconnectAfterXidResponse { xid: i32 },
    DropServerPackets,
}

#[derive(Clone)]
struct ConnectionInterceptor {
    command: Arc<Mutex<Option<ForwardCommand>>>,
}

impl ConnectionInterceptor {
    fn new() -> Self {
        Self { command: Arc::new(Mutex::new(None)) }
    }

    fn consume(&self, expected_command: ForwardCommand) -> bool {
        let mut lock = self.command.lock().unwrap();
        match lock.as_ref() {
            Some(command) if *command == expected_command => {
                lock.take();
                true
            },
            _ => false,
        }
    }

    fn is(&self, command: ForwardCommand) -> bool {
        self.command.lock().unwrap().as_ref() == Some(&command)
    }

    fn intercept(&self, command: ForwardCommand) {
        *self.command.lock().unwrap() = Some(command);
    }
}

#[derive(Copy, Clone, Debug)]
pub struct ReplyHeader {
    pub xid: i32,
    pub zxid: i64,
    pub err: i32,
}

struct PortForwarder {
    local_addr: SocketAddr,
    interceptor: Arc<Mutex<Option<ConnectionInterceptor>>>,
    refusing: Arc<AtomicBool>,
    _task: TaskHandle<()>,
}

impl PortForwarder {
    async fn new(addr: SocketAddr) -> Self {
        let listener = TcpListener::bind(("127.0.0.1", 0u16)).await.unwrap();
        let local_addr = listener.local_addr().unwrap();
        let interceptor = Arc::new(Mutex::new(None));
        let refusing = Arc::new(AtomicBool::new(false));
        let task = asyncs::spawn({
            let interceptor = interceptor.clone();
            let refusing = refusing.clone();
            async move {
                while let Ok((client_stream, _addr)) = listener.accept().await {
                    if refusing.load(Ordering::Relaxed) {
                        continue;
                    }
                    let Ok(server_stream) = TcpStream::connect(addr).await else {
                        continue;
                    };
                    let connection_interceptor = ConnectionInterceptor::new();
                    *interceptor.lock().unwrap() = Some(connection_interceptor.clone());
                    Self::forward(client_stream, server_stream, connection_interceptor).await.ignore();
                }
            }
        })
        .attach();
        Self { local_addr, interceptor, refusing, _task: task }
    }

    fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    /// Closes new connections as if server is down.
    fn refuse(&self, refusing: bool) {
        self.refusing.store(refusing, Ordering::Relaxed);
    }

    fn interceptor(&self) -> Option<ConnectionInterceptor> {
        self.interceptor.lock().unwrap().take()
    }

    async fn forward(
        mut client: TcpStream,
        mut server: TcpStream,
        interceptor: ConnectionInterceptor,
    ) -> Result<(), std::io::Error> {
        let connect_request = Self::read_packet(&mut client).await?;
        Self::write_packet(&mut server, &connect_request).await?;
        let connect_response = Self::read_packet(&mut server).await?;
        Self::write_packet(&mut client, &connect_response).await?;

        let (mut client_reader, mut client_writer) = client.split();
        let (mut server_reader, mut server_writer) = server.split();

        let mut client_packets = pin!({
            let (mut sender, receiver) = futures::channel::mpsc::channel(20);
            asyncs::spawn(async move {
                while let Ok(packet) = Self::read_packet(&mut client_reader).await {
                    sender.send(packet).await.ignore();
                }
            });
            receiver
        });
        let mut server_packets = pin!({
            let (mut sender, receiver) = futures::channel::mpsc::channel(20);
            asyncs::spawn(async move {
                while let Ok((packet, header)) = Self::read_server_packet(&mut server_reader).await {
                    sender.send((packet, header)).await.ignore();
                }
            });
            receiver
        });

        loop {
            select! {
                packet = client_packets.next() => {
                    let Some(packet) = packet else { break };
                    Self::write_packet(&mut server_writer, packet.as_slice()).await.ignore();
                }
                Some((packet, header)) = server_packets.next() => {
                    if interceptor.is(ForwardCommand::DropServerPackets) {
                        continue;
                    }
                    Self::write_packet(&mut client_writer, packet.as_slice()).await.ignore();
                    if interceptor.consume(ForwardCommand::DisconnectAfterXidResponse { xid: header.xid }) {
                        break;
                    }
                }
                complete => break,
            }
        }

        Ok(())
    }

    async fn read_packet<T: AsyncRead + Unpin>(reader: &mut T) -> Result<Vec<u8>, std::io::Error> {
        let mut len_buf = [0; 4];
        let mut data_buf = Vec::new();
        reader.read_exact(&mut len_buf[..]).await?;
        let n = i32::from_be_bytes(len_buf) as usize;
        data_buf.resize(n, 0u8);
        reader.read_exact(data_buf.as_mut_slice()).await?;
        Ok(data_buf)
    }

    async fn read_server_packet<T: AsyncRead + Unpin>(
        reader: &mut T,
    ) -> Result<(Vec<u8>, ReplyHeader), std::io::Error> {
        let packet = Self::read_packet(reader).await?;
        let mut buf = packet.as_slice();
        let xid = buf.get_i32();
        let zxid = buf.get_i64();
        let err = buf.get_i32();
        Ok((packet, ReplyHeader { xid, zxid, err }))
    }

    async fn write_packet<T: AsyncWrite + Unpin>(writer: &mut T, buf: &[u8]) -> Result<(), std::io::Error> {
        let len_buf = (buf.len() as i32).to_be_bytes();
        writer.write_all(&len_buf).await?;
        writer.write_all(buf).await?;
        Ok(())
    }
}

#[asyncs::test]
#[test_log::test]
async fn test_multi_watching() {
    let cluster = Cluster::with_options(Default::default(), Some(Encryption::Raw)).await;

    let cluster_addr =
        SocketAddr::new("127.0.0.1".parse().unwrap(), cluster.by_id(1).get_host_port_ipv4(2181).unwrap());
    let forwarder = PortForwarder::new(cluster_addr).await;

    let client = zk::Client::connect(&forwarder.local_addr().to_string()).await.unwrap();

    let mut state_watcher = client.state_watcher();

    let mut writer = client.new_multi_writer();

    writer.add_create("/a", "/a.0".as_bytes(), PERSISTENT_OPEN).unwrap();
    writer.add_create("/b", "/b.0".as_bytes(), PERSISTENT_OPEN).unwrap();
    writer.add_create("/c", "/c.0".as_bytes(), PERSISTENT_OPEN).unwrap();
    writer.commit().await.unwrap();

    let interceptor = forwarder.interceptor().unwrap();
    interceptor.intercept(ForwardCommand::DisconnectAfterXidResponse {
        // PredefinedXid::Notification
        xid: -1,
    });

    let (_data, _stat, watcher_a) = client.get_and_watch_data("/a").await.unwrap();
    let (_data, _stat, watcher_b) = client.get_and_watch_data("/b").await.unwrap();
    let (_data, _stat, watcher_c) = client.get_and_watch_data("/c").await.unwrap();

    writer.add_set_data("/a", "/a.1".as_bytes(), None).unwrap();
    writer.add_set_data("/b", "/b.1".as_bytes(), None).unwrap();
    writer.add_set_data("/c", "/c.1".as_bytes(), None).unwrap();
    std::mem::drop(writer.commit());

    watcher_a.changed().await;

    state_watcher.wait(zk::SessionState::Disconnected, Some(Duration::from_secs(120))).await;
    state_watcher.wait(zk::SessionState::SyncConnected, Some(Duration::from_secs(120))).await;

    watcher_b.changed().await;
    watcher_c.changed().await;
}

#[asyncs::test]
#[test_log::test]
async fn test_max_request_size() {
    let cluster = Cluster::new().await;
    let client = cluster.custom_client(None, |connector| connector.with_max_request_size(1024)).await.unwrap();
    client.create("/a", Default::default(), PERSISTENT_OPEN).await.unwrap();

    // xid(4) + opcode(4) + path(4 + 2) + data(4 + n) + version(4)
    let data = vec![0u8; 1024 - 22];
    client.set_data("/a", &data, None).await.unwrap();

    let data = vec![0u8; 1024 - 22 + 1];
    assert_that!(client.set_data("/a", &data, None).await.unwrap_err())
        .is_equal_to(zk::Error::BadArguments(&"request exceeds max request size"));
    let mut writer = client.new_multi_writer();
    writer.add_set_data("/a", &data, None).unwrap();
    assert_that!(writer.commit().await.unwrap_err()).is_equal_to(zk::MultiWriteError::RequestFailed {
        source: zk::Error::BadArguments(&"request exceeds max request size"),
    });

    assert_that!(client.state()).is_equal_to(zk::SessionState::SyncConnected);
    assert_that!(client.get_data("/a").await.unwrap().0).is_equal_to(vec![0u8; 1024 - 22]);
}

#[asyncs::test]
#[test_log::test]
async fn test_max_response_size() {
    let cluster = Cluster::new().await;
    let client = cluster.custom_client(None, |connector| connector.with_max_response_size(1024)).await.unwrap();

    // xid(4) + zxid(8) + err(4) + data(4 + n) + stat(68)
    let data = vec![0u8; 1024 - 88];
    client.create("/a", &data, PERSISTENT_OPEN).await.unwrap();
    assert_that!(client.get_data("/a").await.unwrap().0).is_equal_to(data.clone());

    // The connection drops on the oversized reply, so it fails again after reconnect.
    client.create("/b", &[0u8; 1024 - 88 + 1], PERSISTENT_OPEN).await.unwrap();
    assert_that!(client.get_data("/b").await.unwrap_err()).is_equal_to(zk::Error::ConnectionLoss);
    assert_that!(client.get_data("/b").await.unwrap_err()).is_equal_to(zk::Error::ConnectionLoss);

    // The session survives.
    assert_that!(client.get_data("/a").await.unwrap().0).is_equal_to(data);
    assert_that!(client.state()).is_equal_to(zk::SessionState::SyncConnected);
}

#[asyncs::test]
#[test_log::test]
async fn test_fail_requests_queued_while_disconnected() {
    let cluster = Cluster::with_options(Default::default(), Some(Encryption::Raw)).await;

    let cluster_addr =
        SocketAddr::new("127.0.0.1".parse().unwrap(), cluster.by_id(1).get_host_port_ipv4(2181).unwrap());
    let forwarder = PortForwarder::new(cluster_addr).await;

    let client = zk::Client::connector()
        .with_session_timeout(Duration::from_secs(30))
        .with_connection_timeout(Duration::from_secs(1))
        .connect(&forwarder.local_addr().to_string())
        .await
        .unwrap();
    let mut state_watcher = client.state_watcher();
    client.create("/a", "a0".as_bytes(), PERSISTENT_OPEN).await.unwrap();

    // Server goes down.
    forwarder.refuse(true);
    forwarder.interceptor().unwrap().intercept(ForwardCommand::DropServerPackets);
    state_watcher.wait(zk::SessionState::Disconnected, Some(Duration::from_secs(10))).await;

    // Requests fail after a failed connection attempt instead of waiting for reconnection or
    // session expiration, except auth.
    let auth = client.auth("digest", b"bob:xyz");
    let requests = futures::future::join3(
        client.get_data("/a"),
        client.get_and_watch_data("/a"),
        client.create("/b", Default::default(), PERSISTENT_OPEN),
    );
    let (get, watch, create) = select! {
        results = requests => results,
        _ = Timer::after(Duration::from_secs(5)) => panic!("requests made while disconnected are not failed"),
    };
    assert_that!(get.unwrap_err()).is_equal_to(zk::Error::ConnectionLoss);
    assert_that!(watch.err()).is_equal_to(Some(zk::Error::ConnectionLoss));
    assert_that!(create.unwrap_err()).is_equal_to(zk::Error::ConnectionLoss);

    forwarder.refuse(false);
    state_watcher.wait(zk::SessionState::SyncConnected, Some(Duration::from_secs(60))).await;
    auth.await.unwrap();
    assert!(client.list_auth_users().await.unwrap().contains(&zk::AuthUser::new("digest", "bob")));

    // Failed requests are not sent after reconnection.
    assert_that!(client.check_stat("/b").await.unwrap()).is_none();

    let (_data, _stat, watcher) = client.get_and_watch_data("/a").await.unwrap();
    client.set_data("/a", "a1".as_bytes(), None).await.unwrap();
    assert_that!(watcher.changed().await.event_type).is_equal_to(zk::EventType::NodeDataChanged);
}

#[asyncs::test]
#[test_log::test]
async fn test_connection_loss_on_unresponsive_server() {
    let cluster = Cluster::with_options(Default::default(), Some(Encryption::Raw)).await;

    let cluster_addr =
        SocketAddr::new("127.0.0.1".parse().unwrap(), cluster.by_id(1).get_host_port_ipv4(2181).unwrap());
    let forwarder = PortForwarder::new(cluster_addr).await;

    let client = zk::Client::connector()
        .with_session_timeout(Duration::from_secs(6))
        .connect(&forwarder.local_addr().to_string())
        .await
        .unwrap();
    let mut state_watcher = client.state_watcher();
    client.create("/a", "a0".as_bytes(), PERSISTENT_OPEN).await.unwrap();

    // Server still gets requests, but its replies never come back.
    forwarder.interceptor().unwrap().intercept(ForwardCommand::DropServerPackets);
    assert_that!(client.set_data("/a", "a1".as_bytes(), None).await.unwrap_err())
        .is_equal_to(zk::Error::ConnectionLoss);

    state_watcher.wait(zk::SessionState::SyncConnected, Some(Duration::from_secs(60))).await;
    // The request failed with ConnectionLoss, though it did take effect.
    assert_that!(client.get_data("/a").await.unwrap().0).is_equal_to("a1".as_bytes().to_vec());
}

#[asyncs::test]
#[test_log::test]
async fn test_resend_watches_in_multiple_packets() {
    let cluster = Cluster::with_options(Default::default(), Some(Encryption::Raw)).await;

    let cluster_addr =
        SocketAddr::new("127.0.0.1".parse().unwrap(), cluster.by_id(1).get_host_port_ipv4(2181).unwrap());
    let forwarder = PortForwarder::new(cluster_addr).await;

    let client = zk::Client::connect(&forwarder.local_addr().to_string()).await.unwrap();
    let mut state_watcher = client.state_watcher();
    let writer = cluster.client(None).await;
    let create = |path: &String| writer.create(path, Default::default(), PERSISTENT_OPEN);

    // 5 watch kinds x 100 paths x about 610 bytes is about 300KB, so the resend needs 3 SetWatches packets.
    let paths = |kind: &str| (0..100).map(|i| format!("/{kind}-{i}-{}", "x".repeat(600))).collect::<Vec<_>>();
    let (data, exist, child, persistent, recursive) =
        (paths("data"), paths("exist"), paths("child"), paths("persistent"), paths("recursive"));
    try_join_all(data.iter().chain(&child).map(&create)).await.unwrap();

    let data_watchers = try_join_all(data.iter().map(|path| client.get_and_watch_data(path))).await.unwrap();
    let exist_watchers = try_join_all(exist.iter().map(|path| client.check_and_watch_stat(path))).await.unwrap();
    let child_watchers = try_join_all(child.iter().map(|path| client.list_and_watch_children(path))).await.unwrap();
    let persistent_watchers =
        try_join_all(persistent.iter().map(|path| client.watch(path, zk::AddWatchMode::Persistent))).await.unwrap();
    let recursive_watchers =
        try_join_all(recursive.iter().map(|path| client.watch(path, zk::AddWatchMode::PersistentRecursive)))
            .await
            .unwrap();

    // Drop the connection after next notification, the session stays.
    let (_, trigger_watcher) = client.check_and_watch_stat("/trigger").await.unwrap();
    forwarder.interceptor().unwrap().intercept(ForwardCommand::DisconnectAfterXidResponse { xid: -1 });
    writer.create("/trigger", Default::default(), PERSISTENT_OPEN).await.unwrap();
    trigger_watcher.changed().await;
    state_watcher.wait(zk::SessionState::Disconnected, Some(Duration::from_secs(60))).await;
    state_watcher.wait(zk::SessionState::SyncConnected, Some(Duration::from_secs(60))).await;

    // Requests are served after all SetWatches replies, so watches are set again from here.
    assert_that!(client.check_stat("/trigger").await.unwrap()).is_some();

    try_join_all(data.iter().map(|path| writer.set_data(path, Default::default(), None))).await.unwrap();
    try_join_all(exist.iter().chain(&persistent).chain(&recursive).map(&create)).await.unwrap();
    try_join_all(child.iter().map(|path| writer.create(&format!("{path}/0"), Default::default(), PERSISTENT_OPEN)))
        .await
        .unwrap();

    for ((_, _, watcher), path) in data_watchers.into_iter().zip(&data) {
        let event = watcher.changed().await;
        assert_eq!((event.event_type, &event.path), (zk::EventType::NodeDataChanged, path));
    }
    for ((_, watcher), path) in exist_watchers.into_iter().zip(&exist) {
        let event = watcher.changed().await;
        assert_eq!((event.event_type, &event.path), (zk::EventType::NodeCreated, path));
    }
    for ((_, watcher), path) in child_watchers.into_iter().zip(&child) {
        let event = watcher.changed().await;
        assert_eq!((event.event_type, &event.path), (zk::EventType::NodeChildrenChanged, path));
    }
    let persistent_paths = persistent.iter().chain(&recursive);
    for (mut watcher, path) in persistent_watchers.into_iter().chain(recursive_watchers).zip(persistent_paths) {
        assert_eq!(watcher.changed().await, zk::WatchedEvent::new_session(zk::SessionState::Disconnected));
        assert_eq!(watcher.changed().await, zk::WatchedEvent::new_session(zk::SessionState::SyncConnected));
        let event = watcher.changed().await;
        assert_eq!((event.event_type, &event.path), (zk::EventType::NodeCreated, path));
    }
    assert_eq!(client.state(), zk::SessionState::SyncConnected);
}

#[asyncs::test]
#[test_log::test]
async fn test_check_writer() {
    let cluster = Cluster::new().await;
    let client = cluster.client(None).await;

    let mut check_writer = client.new_check_writer("/check", None).unwrap();
    check_writer.add_create("/a", Default::default(), PERSISTENT_OPEN).unwrap();
    assert_that!(check_writer.commit().await.unwrap_err())
        .is_equal_to(zk::CheckWriteError::CheckFailed { source: zk::Error::NoNode });

    let (stat, _sequence) = client.create("/check", Default::default(), PERSISTENT_OPEN).await.unwrap();

    let mut check_writer = client.new_check_writer("/check", Some(stat.version + 1)).unwrap();
    check_writer.add_create("/a", Default::default(), PERSISTENT_OPEN).unwrap();
    assert_that!(check_writer.commit().await.unwrap_err())
        .is_equal_to(zk::CheckWriteError::CheckFailed { source: zk::Error::BadVersion });

    let mut check_writer = client.new_check_writer("/check", Some(stat.version)).unwrap();
    check_writer.add_create("/a", b"a", PERSISTENT_OPEN).unwrap();
    let mut results = check_writer.commit().await.unwrap();
    let created_stat = match results.remove(0) {
        zk::MultiWriteResult::Create { stat, .. } => stat,
        result => panic!("expect create result, got {result:?}"),
    };

    let (data, stat) = client.get_data("/a").await.unwrap();
    assert_that!(created_stat).is_equal_to(stat);
    assert_that!(data).is_equal_to(b"a".to_vec());
}

#[rstest]
#[case::chroot_x("/x")]
#[case::chroot_x_y("/x/y")]
#[asyncs::test]
#[test_log::test]
async fn test_lock_shared(#[case] chroot: &str) {
    let cluster = Cluster::new().await;

    test_lock_with_path(
        &cluster,
        chroot,
        zk::LockPrefix::new_shared("/locks/shared/n-").unwrap(),
        zk::LockPrefix::new_shared("/locks/shared/n-").unwrap(),
    )
    .await;
}

#[rstest]
#[case::chroot_x("/x")]
#[case::chroot_x_y("/x/y")]
#[asyncs::test]
#[test_log::test]
async fn test_lock_custom(#[case] chroot: &str) {
    let cluster = Cluster::new().await;

    let lock1_prefix = zk::LockPrefix::new_custom("/locks/custom/n-abc-".to_string(), "n-").unwrap();
    let lock2_prefix = zk::LockPrefix::new_custom("/locks/custom/n-def-".to_string(), "n-").unwrap();
    test_lock_with_path(&cluster, chroot, lock1_prefix, lock2_prefix).await;
}

#[rstest]
#[case::chroot_x("/x")]
#[case::chroot_x_y("/x/y")]
#[asyncs::test]
#[test_log::test]
async fn test_lock_curator(#[case] chroot: &str) {
    let cluster = Cluster::new().await;

    let lock1_prefix = zk::LockPrefix::new_curator("/locks/curator", "latch-").unwrap();
    let lock2_prefix = zk::LockPrefix::new_curator("/locks/curator", "latch-").unwrap();
    test_lock_with_path(&cluster, chroot, lock1_prefix, lock2_prefix).await;
}

#[asyncs::test]
#[test_log::test]
async fn test_lock_no_node() {
    let cluster = Cluster::new().await;
    let client = cluster.client(None).await;
    let prefix = zk::LockPrefix::new_curator("/a/locks", "latch-").unwrap();
    assert_eq!(client.lock(prefix, b"", zk::Acls::anyone_all()).await.unwrap_err(), zk::Error::NoNode);
}

#[asyncs::test]
#[test_log::test]
async fn test_lock_curator_filter() {
    let cluster = Cluster::new().await;
    let client = cluster.client(None).await;
    let options = zk::LockOptions::new(zk::Acls::anyone_all()).with_ancestor_options(CONTAINER_OPEN.clone()).unwrap();

    let latch_prefix = zk::LockPrefix::new_curator("/locks/curator", "latch-").unwrap();
    let _latch = client.lock(latch_prefix, b"", options.clone()).await.unwrap();

    let lock_prefix = zk::LockPrefix::new_curator("/locks/curator", "lock-").unwrap();
    let _lock = client.lock(lock_prefix, b"", options).await.unwrap();
}

#[asyncs::test]
#[test_log::test]
async fn test_lock_multibyte_sibling() {
    let cluster = Cluster::new().await;
    let client = cluster.client(None).await;
    for chroot in ["/curator", "/shared", "/custom"] {
        client.mkdir(&format!("{chroot}/locks"), PERSISTENT_OPEN).await.unwrap();
        // The last 10 bytes, the length of a lock sequence, start inside "é".
        client.create(&format!("{chroot}/locks/n-é123456789"), b"", PERSISTENT_OPEN).await.unwrap();
    }

    let curator = || zk::LockPrefix::new_curator("/locks", "n-").unwrap();
    test_lock_with_path(&cluster, "/curator", curator(), curator()).await;

    let shared = || zk::LockPrefix::new_shared("/locks/n-").unwrap();
    test_lock_with_path(&cluster, "/shared", shared(), shared()).await;

    let lock1_prefix = zk::LockPrefix::new_custom("/locks/n-abc-".to_string(), "n-").unwrap();
    let lock2_prefix = zk::LockPrefix::new_custom("/locks/n-def-".to_string(), "n-").unwrap();
    test_lock_with_path(&cluster, "/custom", lock1_prefix, lock2_prefix).await;
}

/// Dropping the last client right after dropping a lock guard must still terminate the session
/// promptly; lock node cleanup on drop must not delay shutdown.
#[asyncs::test]
#[test_log::test]
async fn test_lock_drop_then_close_terminates() {
    let cluster = Cluster::new().await;
    let client = cluster.client(None).await;
    let options = zk::LockOptions::new(zk::Acls::anyone_all()).with_ancestor_options(CONTAINER_OPEN.clone()).unwrap();

    let lock_prefix = zk::LockPrefix::new_curator("/locks/curator", "lock-").unwrap();
    let lock = client.lock(lock_prefix, b"", options).await.unwrap();

    // Subscribe before dropping so we can still observe state after the client is gone.
    let mut state_watcher = client.state_watcher();

    drop(lock);
    drop(client);

    // Times out if the session fails to terminate.
    state_watcher.wait(zk::SessionState::Closed, Some(Duration::from_secs(30))).await;
}

#[allow(unused_must_use)] // semi-asynchronous future
async fn test_lock_with_path(
    cluster: &Cluster,
    chroot: &str,
    lock1_prefix: zk::LockPrefix<'static>,
    lock2_prefix: zk::LockPrefix<'static>,
) {
    let client1 = connect(cluster, chroot).await;
    let client2 = connect(cluster, chroot).await;

    let options = zk::LockOptions::new(zk::Acls::anyone_all()).with_ancestor_options(CONTAINER_OPEN.clone()).unwrap();

    let lock1 = client1.lock(lock1_prefix, b"", options.clone()).await.unwrap();
    let contender2 = asyncs::spawn(async move {
        let lock2 = client2.lock(lock2_prefix, b"", options).await.unwrap();
        let (data, stat) = lock2.client().get_data("/lock-path").await.unwrap();
        lock2.set_data("/lock-path", lock2.lock_path().as_bytes(), None).await.unwrap();
        lock2.delete("/tmp1", None).await.unwrap();
        (data, stat)
    });

    // Let lock2 get chance to chime in.
    Timer::after(Duration::from_millis(100)).await;

    let lock1_path = lock1.lock_path().to_string();

    let (stat, _) = lock1.create("/lock-path", lock1_path.as_bytes(), PERSISTENT_OPEN).await.unwrap();

    // Semi-asynchronous data request, no need to await.
    lock1.create("/tmp1", b"", PERSISTENT_OPEN);
    client1.delete(&lock1_path, None).await.unwrap();
    assert_that!(lock1.create("/tmp2", b"", PERSISTENT_OPEN).await.unwrap_err())
        .is_equal_to(zk::Error::RuntimeInconsistent);

    drop(lock1);
    assert_that!(contender2.await.unwrap()).is_equal_to((lock1_path.as_bytes().to_vec(), stat));
    assert_that!(client1.check_stat("/tmp1").await.unwrap()).is_equal_to(None);

    let (data, _stat) = client1.get_data("/lock-path").await.unwrap();
    let lock2_path = String::from_utf8(data).unwrap();

    // Let background delete get chance to chime in.
    Timer::after(Duration::from_millis(100)).await;
    assert_that!(client1.check_stat(&lock1_path).await.unwrap()).is_equal_to(None);
    assert_that!(client1.check_stat(&lock2_path).await.unwrap()).is_equal_to(None);
}

#[asyncs::test]
#[test_log::test]
async fn test_no_node() {
    let cluster = Cluster::new().await;
    let client = cluster.client(None).await;

    assert_eq!(client.check_stat("/nonexistent").await.unwrap(), None);
    assert_eq!(client.get_data("/nonexistent").await.unwrap_err(), zk::Error::NoNode);
    assert_eq!(client.get_and_watch_data("/nonexistent").await.unwrap_err(), zk::Error::NoNode);
    assert_eq!(client.get_children("/nonexistent").await.unwrap_err(), zk::Error::NoNode);
    assert_eq!(client.get_and_watch_children("/nonexistent").await.unwrap_err(), zk::Error::NoNode);
    assert_eq!(client.list_children("/nonexistent").await.unwrap_err(), zk::Error::NoNode);
    assert_eq!(client.list_and_watch_children("/nonexistent").await.unwrap_err(), zk::Error::NoNode);
    assert_eq!(
        client.create("/nonexistent/child", Default::default(), PERSISTENT_OPEN).await.unwrap_err(),
        zk::Error::NoNode
    );
}

#[asyncs::test]
#[test_log::test]
async fn test_request_order() {
    let cluster = Cluster::new().await;
    let client = cluster.client(None).await;

    let path = "/abc";
    let child_path = "/abc/efg";

    let create = client.create(path, Default::default(), PERSISTENT_OPEN);
    let get_data = client.get_and_watch_children(path);
    let get_child_data = client.get_data(child_path);
    let (child_stat, _) = client.create(child_path, Default::default(), PERSISTENT_OPEN).await.unwrap();
    let (stat, _) = create.await.unwrap();

    assert_that!(child_stat.czxid).is_greater_than(stat.czxid);

    let (children, stat1, watcher) = get_data.await.unwrap();

    assert_that!(children).is_empty();
    assert_that!(stat1).is_equal_to(stat);

    let child_event = watcher.changed().await;
    assert_that!(child_event.event_type).is_equal_to(zk::EventType::NodeChildrenChanged);
    assert_that!(child_event.path).is_equal_to(path.to_owned());

    assert_that!(get_child_data.await).is_equal_to(Err(zk::Error::NoNode));
}

#[asyncs::test]
#[test_log::test]
async fn test_data_node() {
    let cluster = Cluster::new().await;
    let client = cluster.client(None).await;

    let path = "/abc";
    let data = random_data();
    let (stat, sequence) = client.create(path, &data, PERSISTENT_OPEN).await.unwrap();
    assert_eq!(sequence.into_i64(), -1);

    assert_eq!(stat, client.check_stat(path).await.unwrap().unwrap());
    assert_eq!((data, stat), client.get_data(path).await.unwrap());
    assert_eq!((vec![], stat), client.get_children(path).await.unwrap());
    assert_eq!(Vec::<String>::new(), client.list_children(path).await.unwrap());

    client.delete(path, None).await.unwrap();
    assert_eq!(client.check_stat(path).await.unwrap(), None);
}

#[asyncs::test]
#[test_log::test]
async fn test_create_root() {
    let cluster = Cluster::new().await;
    let client = cluster.client(None).await.chroot("/a").unwrap();
    assert_that!(client.create("/", &[], PERSISTENT_OPEN).await.unwrap_err())
        .is_equal_to(zk::Error::BadArguments(&"can not create root node"));
    assert_that!(client.mkdir("/", PERSISTENT_OPEN).await.unwrap_err())
        .is_equal_to(zk::Error::BadArguments(&"can not create root node"));
}

#[asyncs::test]
#[test_log::test]
async fn test_create_sequential() {
    let cluster = Cluster::new().await;
    let client = cluster.client(None).await;

    let prefix = "/PREFIX-";
    let data = random_data();
    let (stat1, sequence1) = client
        .create(prefix, &data, &zk::CreateMode::PersistentSequential.with_acls(zk::Acls::anyone_all()))
        .await
        .unwrap();
    let (stat2, sequence2) = client
        .create(prefix, &data, &zk::CreateMode::EphemeralSequential.with_acls(zk::Acls::anyone_all()))
        .await
        .unwrap();

    assert!(sequence2.into_i64() > sequence1.into_i64());

    let path1 = format!("{prefix}{sequence1}");
    let path2 = format!("{prefix}{sequence2}");
    assert_eq!((data.clone(), stat1), client.get_data(&path1).await.unwrap());
    assert_eq!((data, stat2), client.get_data(&path2).await.unwrap());
}

#[asyncs::test]
#[test_log::test]
async fn test_create_ttl() {
    let cluster = Cluster::with_properties(vec![
        "-Dzookeeper.extendedTypesEnabled=true",
        "-Dznode.container.checkIntervalMs=1000",
    ])
    .await;
    let client = cluster.client(None).await;

    let ttl_options = PERSISTENT_OPEN.clone().with_ttl(Duration::from_millis(500));
    client.create("/ttl", &[], &ttl_options).await.unwrap();
    client.create("/ttl/child", &[], PERSISTENT_OPEN).await.unwrap();
    Timer::after(Duration::from_secs(4)).await;
    client.delete("/ttl/child", None).await.unwrap();
    Timer::after(Duration::from_secs(4)).await;
    assert_that!(client.delete("/ttl", None).await.unwrap_err()).is_equal_to(zk::Error::NoNode);
}

#[asyncs::test]
#[test_log::test]
async fn test_create_container() {
    let cluster = Cluster::with_properties(vec![
        "-Dzookeeper.extendedTypesEnabled=true",
        "-Dznode.container.checkIntervalMs=1000",
    ])
    .await;
    let client = cluster.client(None).await;

    client.create("/container", &[], &zk::CreateMode::Container.with_acls(zk::Acls::anyone_all())).await.unwrap();
    client.create("/container/child", &[], PERSISTENT_OPEN).await.unwrap();
    Timer::after(Duration::from_secs(4)).await;
    client.delete("/container/child", None).await.unwrap();
    Timer::after(Duration::from_secs(4)).await;
    assert_that!(client.delete("/container", None).await.unwrap_err()).is_equal_to(zk::Error::NoNode);
}

#[rstest::rstest]
#[case::version_3_3("3.3")]
#[case::version_3_4("3.4")]
#[asyncs::test]
#[test_log::test]
async fn test_zookeeper_old_server(#[case] tag: &'static str) {
    let cluster = Cluster::with_options(ClusterOptions { tag, ..Default::default() }, Some(Encryption::Raw)).await;

    let client = cluster.custom_client(None, |connector| connector.with_server_version(3, 4, u32::MAX)).await.unwrap();
    let (stat, _sequence) = client.create("/a", b"a1", PERSISTENT_OPEN).await.unwrap();
    assert_that!(stat.is_invalid()).is_true();

    let (data, stat) = client.get_data("/a").await.unwrap();
    assert_eq!(data, b"a1".to_vec());
    assert_eq!(stat.version, 0);

    let (data, stat, watcher) = client.get_and_watch_data("/a").await.unwrap();
    assert_eq!(data, b"a1".to_vec());
    assert_eq!(stat.version, 0);

    let stat = client.set_data("/a", b"a2", Some(0)).await.unwrap();
    assert_eq!(stat.version, 1);

    let event = watcher.changed().await;
    assert_eq!(event.path, "/a");
    assert_eq!(event.zxid, -1);
    assert_eq!(event.event_type, zk::EventType::NodeDataChanged);

    let (data, stat, watcher) = client.get_and_watch_data("/a").await.unwrap();
    assert_eq!(data, b"a2".to_vec());
    assert_eq!(stat.version, 1);

    client.delete("/a", Some(1)).await.unwrap();

    let event = watcher.changed().await;
    assert_eq!(event.path, "/a");
    assert_eq!(event.zxid, -1);
    assert_eq!(event.event_type, zk::EventType::NodeDeleted);
}

#[asyncs::test]
#[test_log::test]
async fn test_mkdir() {
    let cluster = Cluster::new().await;
    let client = cluster.client(None).await;

    client.mkdir("/a/b/c/d", PERSISTENT_OPEN).await.unwrap();
    let _stat = client.check_stat("/a/b/c/d").await.unwrap().unwrap();

    client.mkdir("/a/./b/c", PERSISTENT_OPEN).await.unwrap_err();
    client.mkdir("/a/b/c", &zk::CreateMode::Ephemeral.with_acls(zk::Acls::anyone_all())).await.unwrap_err();
    client.mkdir("/a/b/c", &zk::CreateMode::PersistentSequential.with_acls(zk::Acls::anyone_all())).await.unwrap_err();

    let _client = client.clone().chroot("/x").unwrap();
    assert_that!(_client.mkdir("/a/b/c", PERSISTENT_OPEN).await.unwrap_err()).is_equal_to(zk::Error::NoNode);
}

#[asyncs::test]
#[test_log::test]
async fn test_descendants_number() {
    let cluster = Cluster::new().await;
    let client = cluster.client(None).await;

    let path = "/abc";
    let child_path = "/abc/efg";
    let grandchild_path = "/abc/efg/123";

    assert_eq!(client.count_descendants_number(path).await.unwrap_err(), zk::Error::NoNode);
    assert_eq!(client.count_descendants_number(child_path).await.unwrap_err(), zk::Error::NoNode);
    assert_eq!(client.count_descendants_number(grandchild_path).await.unwrap_err(), zk::Error::NoNode);

    let root_childrens = client.count_descendants_number("/").await.unwrap();

    client.create(path, Default::default(), PERSISTENT_OPEN).await.unwrap();
    assert_eq!(client.count_descendants_number("/").await.unwrap(), 1 + root_childrens);
    assert_eq!(client.count_descendants_number(path).await.unwrap(), 0);
    assert_eq!(client.count_descendants_number(child_path).await.unwrap_err(), zk::Error::NoNode);
    assert_eq!(client.count_descendants_number(grandchild_path).await.unwrap_err(), zk::Error::NoNode);

    client.create(child_path, Default::default(), PERSISTENT_OPEN).await.unwrap();
    assert_eq!(client.count_descendants_number("/").await.unwrap(), 2 + root_childrens);
    assert_eq!(client.count_descendants_number(path).await.unwrap(), 1);
    assert_eq!(client.count_descendants_number(child_path).await.unwrap(), 0);
    assert_eq!(client.count_descendants_number(grandchild_path).await.unwrap_err(), zk::Error::NoNode);

    client.create(grandchild_path, Default::default(), PERSISTENT_OPEN).await.unwrap();
    assert_eq!(client.count_descendants_number("/").await.unwrap(), 3 + root_childrens);
    assert_eq!(client.count_descendants_number(path).await.unwrap(), 2);
    assert_eq!(client.count_descendants_number(child_path).await.unwrap(), 1);
    assert_eq!(client.count_descendants_number(grandchild_path).await.unwrap(), 0);
}

trait IntoSorted {
    fn into_sorted(self) -> Self;
}

impl<T> IntoSorted for Vec<T>
where
    T: Ord,
{
    fn into_sorted(mut self) -> Self {
        self.sort();
        self
    }
}

#[asyncs::test]
#[test_log::test]
async fn test_ephemerals() {
    let cluster = Cluster::new().await;
    let client = cluster.client(None).await;

    let path = "/abc";
    let child_path = "/abc/efg";
    let grandchild_path = "/abc/efg/123";

    // No Error::NoNode for not exist path.
    assert_eq!(Vec::<String>::new(), client.list_ephemerals(path).await.unwrap());

    let acl = zk::Acls::anyone_all();
    let persistent_options = zk::CreateMode::Persistent.with_acls(acl);
    let ephemeral_options = zk::CreateMode::Ephemeral.with_acls(acl);
    let ephemeral_sequential_options = zk::CreateMode::EphemeralSequential.with_acls(acl);

    let mut root_ephemerals = Vec::new();

    client.create(path, Default::default(), &persistent_options).await.unwrap();
    client.create(child_path, Default::default(), &ephemeral_options).await.unwrap();
    root_ephemerals.push(child_path.to_string());

    assert_eq!(
        client.create(grandchild_path, Default::default(), &ephemeral_options).await.unwrap_err(),
        zk::Error::NoChildrenForEphemerals
    );

    for prefix in ["/ephemeral-i", "/abc/ephemeral-i"] {
        let (_, sequence1) = client.create(prefix, Default::default(), &ephemeral_sequential_options).await.unwrap();
        let (_, sequence2) = client.create(prefix, Default::default(), &ephemeral_sequential_options).await.unwrap();
        let (_, sequence3) = client.create(prefix, Default::default(), &ephemeral_sequential_options).await.unwrap();
        root_ephemerals.push(format!("{prefix}{sequence1}"));
        root_ephemerals.push(format!("{prefix}{sequence2}"));
        root_ephemerals.push(format!("{prefix}{sequence3}"));

        assert!(sequence2 > sequence1);
        assert!(sequence3 > sequence2);
    }

    root_ephemerals.sort();
    assert_eq!(root_ephemerals, client.list_ephemerals("/").await.unwrap().into_sorted());

    // List ephemerals from ephemeral node path.
    assert_eq!(vec![child_path], client.list_ephemerals(child_path).await.unwrap().into_sorted());

    // Ephemeral paths are located at client root but not ZooKeeper root.
    let path_ephemerals: Vec<_> =
        root_ephemerals.iter().filter(|p| p.strip_prefix(path).is_some()).map(|p| p.to_string()).collect();

    let path_root_ephemerals: Vec<_> =
        root_ephemerals.iter().filter_map(|p| p.strip_prefix(path)).map(|p| p.to_string()).collect();

    let path_root_client = client.clone().chroot(path).unwrap();

    assert_eq!(path_ephemerals, client.list_ephemerals(path).await.unwrap().into_sorted());
    assert_eq!(path_root_ephemerals, path_root_client.list_ephemerals("/").await.unwrap().into_sorted());

    let child_root_client = client.clone().chroot(child_path).unwrap();
    assert_eq!(vec!["/"], child_root_client.list_ephemerals("/").await.unwrap().into_sorted());
}

#[asyncs::test]
#[test_log::test]
async fn test_chroot() {
    let cluster = Cluster::new().await;
    let client = cluster.client(None).await;

    assert_eq!(client.path(), "/");
    let client = client.chroot("abc").unwrap_err();
    assert_eq!(client.path(), "/");

    let path = "/abc";
    let data = random_data();
    let child_path = "/abc/efg";
    let child_data = random_data();
    let grandchild_path = "/abc/efg/123";

    let (stat, _) = client.create(path, &data, PERSISTENT_OPEN).await.unwrap();

    let path_client = client.clone().chroot(path).unwrap();
    assert_eq!(path_client.path(), path);
    assert_eq!((data, stat), path_client.get_data("/").await.unwrap());

    let relative_child_path = child_path.strip_prefix(path).unwrap();
    let (child_stat, _) = path_client.create(relative_child_path, &child_data, PERSISTENT_OPEN).await.unwrap();
    assert_eq!((child_data.clone(), child_stat), path_client.get_data(relative_child_path).await.unwrap());
    assert_eq!((child_data.clone(), child_stat), client.get_data(child_path).await.unwrap());

    let child_client = client.clone().chroot(child_path.to_string()).unwrap();
    assert_eq!(child_client.path(), child_path);
    assert_eq!((child_data.clone(), child_stat), child_client.get_data("/").await.unwrap());

    let relative_grandchild_path = grandchild_path.strip_prefix(path).unwrap();
    let (_, grandchild_watcher) = client.check_and_watch_stat(grandchild_path).await.unwrap();
    let (_, relative_grandchild_watcher) = path_client.check_and_watch_stat(relative_grandchild_path).await.unwrap();

    client.create(grandchild_path, Default::default(), PERSISTENT_OPEN).await.unwrap();

    let grandchild_event = grandchild_watcher.changed().await;
    let relative_grandchild_event = relative_grandchild_watcher.changed().await;

    assert_eq!(grandchild_event.event_type, zk::EventType::NodeCreated);
    assert_eq!(relative_grandchild_event.event_type, zk::EventType::NodeCreated);
    assert_eq!(grandchild_event.path, grandchild_path);
    assert_eq!(relative_grandchild_event.path, relative_grandchild_path);
}

#[asyncs::test]
#[test_log::test]
async fn test_auth() {
    let cluster = Cluster::new().await;
    let client = cluster.client(None).await;

    let scheme = "digest";
    let user = "bob";
    let auth = b"bob:xyz";
    let authed_user = zk::AuthUser::new(scheme, user);

    client.auth(scheme, auth).await.unwrap();
    let authed_users = client.list_auth_users().await.unwrap();
    assert!(authed_users.contains(&authed_user));

    let authed_client = cluster.custom_client(None, |connector| connector.with_auth(scheme, auth)).await.unwrap();

    authed_client.auth(scheme, auth).await.unwrap();
    let authed_users = client.list_auth_users().await.unwrap();
    assert!(authed_users.contains(&authed_user));
}

#[asyncs::test]
#[test_log::test]
async fn test_no_auth() {
    let cluster = Cluster::with_options(Default::default(), Some(Encryption::Raw)).await;
    let client = cluster.client(None).await;

    let scheme = "digest";
    let auth = b"bob:xyz";

    client.auth(scheme, auth).await.unwrap();
    client
        .create("/acl_test", b"my_data", &zk::CreateMode::Persistent.with_acls(zk::Acls::creator_all()))
        .await
        .unwrap();
    assert_eq!(client.get_data("/acl_test").await.unwrap().0, b"my_data".to_vec());

    let no_auth_client = cluster.client(None).await;
    assert_eq!(no_auth_client.get_data("/acl_test").await.unwrap_err(), zk::Error::NoAuth);
    assert_eq!(no_auth_client.set_data("/acl_test", b"set_my_data", None).await.unwrap_err(), zk::Error::NoAuth);

    client
        .create("/acl_test_2", b"my_data", &zk::CreateMode::Persistent.with_acls(zk::Acls::anyone_read()))
        .await
        .unwrap();
    assert_eq!(client.get_data("/acl_test_2").await.unwrap().0, b"my_data".to_vec());
    assert_eq!(client.set_data("/acl_test_2", b"set_my_data", None).await.unwrap_err(), zk::Error::NoAuth);

    assert_eq!(no_auth_client.get_data("/acl_test_2").await.unwrap().0, b"my_data".to_vec());
    assert_eq!(no_auth_client.set_data("/acl_test_2", b"set_my_data", None).await.unwrap_err(), zk::Error::NoAuth);
}

#[asyncs::test]
#[test_log::test]
#[should_panic(expected = "AuthFailed")]
async fn test_auth_failed() {
    let cluster = Cluster::with_options(
        ClusterOptions {
            configs: vec![
                "authProvider.1=org.apache.zookeeper.server.auth.SASLAuthenticationProvider",
                "enforce.auth.enabled=true",
                "enforce.auth.schemes=sasl",
                "sessionRequireClientSASLAuth=true",
            ],
            ..Default::default()
        },
        None,
    )
    .await;
    cluster.client(None).await;
}

#[asyncs::test]
#[test_log::test]
async fn test_delete() {
    let cluster = Cluster::new().await;
    let client = cluster.client(None).await;

    let path = "/abc";
    let (stat, _) = client.create(path, Default::default(), PERSISTENT_OPEN).await.unwrap();

    let child_path = "/abc/efg";
    let (child_stat, _) = client.create(child_path, Default::default(), PERSISTENT_OPEN).await.unwrap();

    assert_eq!(client.delete(path, Some(stat.version)).await.unwrap_err(), zk::Error::NotEmpty);
    assert_eq!(client.delete(child_path, Some(child_stat.version + 1)).await.unwrap_err(), zk::Error::BadVersion);
    client.delete(child_path, Some(child_stat.version)).await.unwrap();
    assert_eq!(client.delete(child_path, None).await.unwrap_err(), zk::Error::NoNode);
    client.delete(path, Some(stat.version)).await.unwrap();
}

#[asyncs::test]
#[test_log::test]
async fn test_oneshot_watcher() {
    let cluster = Cluster::new().await;
    let client = cluster.client(None).await;

    let path = "/abc";
    let child_path = "/abc/efg";

    // Drop last watchers.
    let (_, stat_watcher) = client.check_and_watch_stat(path).await.unwrap();
    drop(stat_watcher);
    let (_, child_stat_watcher) = client.check_and_watch_stat(child_path).await.unwrap();
    drop(child_stat_watcher);

    // Stat watcher for node creation.
    let (stat, stat_watcher) = client.check_and_watch_stat(path).await.unwrap();
    let (_, child_stat_watcher) = client.check_and_watch_stat(child_path).await.unwrap();
    assert_eq!(stat, None);
    let (stat, _) = client.create(path, Default::default(), PERSISTENT_OPEN).await.unwrap();

    let event = stat_watcher.changed().await;
    assert_eq!(event.event_type, zk::EventType::NodeCreated);
    assert_eq!(event.path, path);

    eprintln!("stat watcher done");

    let (_, stat_watcher) = client.check_and_watch_stat(path).await.unwrap();
    let (get_data, get_stat, get_watcher) = client.get_and_watch_data(path).await.unwrap();
    let (_, get_children_stat, get_children_watcher) = client.get_and_watch_children(path).await.unwrap();
    let (_, list_children_watcher) = client.list_and_watch_children(path).await.unwrap();
    let (_, stat_watcher_same) = client.check_and_watch_stat(path).await.unwrap();
    let (_, _, get_watcher_same) = client.get_and_watch_data(path).await.unwrap();

    assert_eq!((vec![], stat), (get_data, get_stat));
    assert_eq!(stat, get_children_stat);

    let (_, stat_receiving_watcher) = client.check_and_watch_stat(path).await.unwrap();
    let (_, _, get_receiving_watcher) = client.get_and_watch_data(path).await.unwrap();
    let (_, stat_received_watcher) = client.check_and_watch_stat(path).await.unwrap();
    let (_, _, get_received_watcher) = client.get_and_watch_data(path).await.unwrap();

    // Drop watchers before event.
    let (_, drop_watcher1) = client.check_and_watch_stat(path).await.unwrap();
    let (_, _, drop_watcher2) = client.get_and_watch_data(path).await.unwrap();
    let (_, _, drop_watcher3) = client.get_and_watch_children(path).await.unwrap();
    let (_, drop_watcher4) = client.list_and_watch_children(path).await.unwrap();
    drop(drop_watcher1);
    drop(drop_watcher2);
    drop(drop_watcher3);
    drop(drop_watcher4);

    // Child creation.
    client.create(child_path, Default::default(), PERSISTENT_OPEN).await.unwrap();

    let child_event = list_children_watcher.changed().await;
    assert_eq!(child_event.event_type, zk::EventType::NodeChildrenChanged);
    assert_eq!(child_event.path, path);
    assert_eq!(child_event, get_children_watcher.changed().await);

    let event = child_stat_watcher.changed().await;
    assert_eq!(event.event_type, zk::EventType::NodeCreated);
    assert_eq!(event.path, child_path);

    eprintln!("child creation done");

    let (_, list_children_watcher) = client.list_and_watch_children(path).await.unwrap();
    let (_, _, get_children_watcher) = client.get_and_watch_children(path).await.unwrap();

    let (_, drop_watcher1) = client.list_and_watch_children(path).await.unwrap();
    let (_, _, drop_watcher2) = client.get_and_watch_children(path).await.unwrap();

    let (_, remove_watcher1) = client.list_and_watch_children(path).await.unwrap();
    let (_, _, remove_watcher2) = client.get_and_watch_children(path).await.unwrap();

    // Child deletion.
    client.delete(child_path, None).await.unwrap();

    let child_event = list_children_watcher.changed().await;
    assert_eq!(child_event.event_type, zk::EventType::NodeChildrenChanged);
    assert_eq!(child_event.path, path);
    assert_eq!(child_event, get_children_watcher.changed().await);

    // Drop or remove watchers after event delivered.
    drop(drop_watcher1);
    drop(drop_watcher2);
    drop(remove_watcher1);
    drop(remove_watcher2);

    let (_, list_children_watcher) = client.list_and_watch_children(path).await.unwrap();
    let (_, _, get_children_watcher) = client.get_and_watch_children(path).await.unwrap();

    eprintln!("child deletion done");

    // Node data change.

    // Drop receiving watcher.
    let mut get_receiving_watcher_future = get_receiving_watcher.changed();
    select! {
        biased;
        _ = unsafe { Pin::new_unchecked(&mut get_receiving_watcher_future) } => {},
        _ = future::ready(()) => {},
    }
    drop(get_receiving_watcher_future);
    let mut stat_receiving_watcher_future = stat_receiving_watcher.changed();
    select! {
        biased;
        _ = unsafe { Pin::new_unchecked(&mut stat_receiving_watcher_future) } => {},
        _ = future::ready(()) => {},
    }
    drop(stat_receiving_watcher_future);

    client.set_data(path, Default::default(), None).await.unwrap();

    // Drop probably received watcher.
    let mut get_received_watcher_future = get_received_watcher.changed();
    select! {
        biased;
        _ = unsafe { Pin::new_unchecked(&mut get_received_watcher_future) } => {},
        _ = future::ready(()) => {},
    }
    drop(get_received_watcher_future);

    let node_event = get_watcher.changed().await;
    assert_eq!(node_event.event_type, zk::EventType::NodeDataChanged);
    assert_eq!(node_event.path, path);
    assert_eq!(node_event, stat_watcher.changed().await);
    assert_eq!(node_event, get_watcher_same.changed().await);
    assert_eq!(node_event, stat_watcher_same.changed().await);

    // Drop received watcher.
    let mut stat_received_watcher_future = stat_received_watcher.changed();
    select! {
        biased;
        _ = unsafe { Pin::new_unchecked(&mut stat_received_watcher_future) } => {},
        _ = future::ready(()) => {},
    }
    drop(stat_received_watcher_future);

    eprintln!("node data change done");

    let (_, _, get_watcher) = client.get_and_watch_data(path).await.unwrap();
    let (_, stat_watcher) = client.check_and_watch_stat(path).await.unwrap();

    let (_, _, drop_watcher) = client.get_and_watch_data(path).await.unwrap();
    let (_, remove_watcher) = client.check_and_watch_stat(path).await.unwrap();

    // Node deletion.
    client.delete(path, None).await.unwrap();

    // Drop or remove watchers after event happened.
    drop(drop_watcher);
    drop(remove_watcher);

    let node_event = get_watcher.changed().await;
    assert_eq!(node_event.event_type, zk::EventType::NodeDeleted);
    assert_eq!(node_event.path, path);
    assert_eq!(node_event, stat_watcher.changed().await);
    assert_eq!(node_event, get_children_watcher.changed().await);
    assert_eq!(node_event, list_children_watcher.changed().await);

    eprintln!("node deletion done");
}

#[asyncs::test]
#[test_log::test]
async fn test_config_watch() {
    let cluster = Cluster::new().await;

    let client1 = cluster.client(Some("/root")).await;
    let (config_bytes, stat, watcher) = client1.get_and_watch_config().await.unwrap();

    let client2 = cluster.client(None).await;
    client2.auth("digest", b"super:test").await.unwrap();
    client2.set_data("/zookeeper/config", &config_bytes, Some(stat.version)).await.unwrap();

    let event = watcher.changed().await;
    assert_eq!(event.event_type, zk::EventType::NodeDataChanged);
    assert_eq!(event.path, "/zookeeper/config");
}

#[asyncs::test]
#[test_log::test]
async fn test_persistent_watcher_passive_remove() {
    let cluster = Cluster::new().await;
    let client = cluster.client(None).await;

    let path = "/abc";
    let child_path = "/abc/efg";
    let grandchild_path = "/abc/efg/123";

    client.create(path, Default::default(), PERSISTENT_OPEN).await.unwrap();
    client.create(child_path, Default::default(), PERSISTENT_OPEN).await.unwrap();
    client.create(grandchild_path, Default::default(), PERSISTENT_OPEN).await.unwrap();
    let (_, root_child_watcher) = client.list_and_watch_children("/").await.unwrap();

    // Two watchers on same path, drop persistent watcher has no effect.
    let (_, children_watcher) = client.list_and_watch_children(child_path).await.unwrap();
    let persistent_watcher = client.watch(child_path, zk::AddWatchMode::Persistent).await.unwrap();
    drop(persistent_watcher);

    client.delete(grandchild_path, None).await.unwrap();
    let child_event = children_watcher.changed().await;
    assert_eq!(child_event.event_type, zk::EventType::NodeChildrenChanged);
    assert_eq!(child_event.path, child_path);

    // Now, no watcher remains, this deletion will detect dangling persistent watcher.
    client.delete(child_path, None).await.unwrap();

    // No other watchers should be affected.
    client.delete(path, None).await.unwrap();
    let child_event = root_child_watcher.changed().await;
    assert_eq!(child_event.event_type, zk::EventType::NodeChildrenChanged);
    assert_eq!(child_event.path, "/");
}

#[asyncs::test]
#[test_log::test]
async fn test_fail_watch_with_multiple_unwatching() {
    let cluster = Cluster::new().await;
    let client = cluster.client(None).await;

    let (_, exist_watcher1) = client.check_and_watch_stat("/a1").await.unwrap();
    let (_, exist_watcher2) = client.check_and_watch_stat("/a2").await.unwrap();

    let mut state_watcher = client.state_watcher();

    let data_watching1 = client.get_and_watch_data("/a1");
    let data_watching2 = client.get_and_watch_data("/a2");

    drop(exist_watcher1);
    drop(exist_watcher2);

    assert_that!(data_watching1.await.unwrap_err()).is_equal_to(zk::Error::NoNode);
    assert_that!(data_watching2.await.unwrap_err()).is_equal_to(zk::Error::NoNode);

    select! {
        state = state_watcher.changed() => panic!("expect no state update, but got {state}"),
        _ = Timer::after(Duration::from_millis(10)) => {},
    }
}

#[asyncs::test]
#[test_log::test]
async fn test_fail_watch_with_concurrent_passive_remove() {
    let cluster = Cluster::new().await;
    let client = cluster.client(None).await;

    let recursive_watcher = client.watch("/a", zk::AddWatchMode::PersistentRecursive).await.unwrap();
    let data_watching = client.get_and_watch_data("/a");
    let persistent_watching = client.watch("/a", zk::AddWatchMode::Persistent);
    drop(recursive_watcher);

    assert_that!(data_watching.await.unwrap_err()).is_equal_to(zk::Error::NoNode);
    let mut persistent_watcher = persistent_watching.await.unwrap();

    client.create("/a", b"a", PERSISTENT_OPEN).await.unwrap();

    let event = persistent_watcher.changed().await;
    assert_that!(event.event_type).is_equal_to(zk::EventType::NodeCreated);
    assert_that!(event.path).is_same_string_to("/a");
}

#[asyncs::test]
#[test_log::test]
async fn test_persistent_watcher() {
    let cluster = Cluster::new().await;
    let client = cluster.client(None).await;

    let path = "/abc";
    let child_path = "/abc/efg";
    let grandchild_path = "/abc/efg/123";
    let unrelated_path = "/xyz";

    // Remove last watchers.
    let root_recursive_watcher = client.watch("/", zk::AddWatchMode::PersistentRecursive).await.unwrap();
    let path_persistent_watcher = client.watch(path, zk::AddWatchMode::PersistentRecursive).await.unwrap();
    drop(root_recursive_watcher);
    drop(path_persistent_watcher);
    Timer::after(Duration::from_millis(10)).await;

    let mut root_recursive_watcher = client.watch("/", zk::AddWatchMode::PersistentRecursive).await.unwrap();
    let mut path_recursive_watcher = client.watch(path, zk::AddWatchMode::PersistentRecursive).await.unwrap();
    let mut path_persistent_watcher = client.watch(path, zk::AddWatchMode::Persistent).await.unwrap();

    let root_recursive_watcher1 = client.watch("/", zk::AddWatchMode::PersistentRecursive).await.unwrap();
    let path_persistent_watcher1 = client.watch(path, zk::AddWatchMode::Persistent).await.unwrap();
    let root_recursive_watcher2 = client.watch("/", zk::AddWatchMode::PersistentRecursive).await.unwrap();
    let path_persistent_watcher2 = client.watch(path, zk::AddWatchMode::Persistent).await.unwrap();
    let mut root_recursive_watcher3 = client.watch("/", zk::AddWatchMode::PersistentRecursive).await.unwrap();
    let path_persistent_watcher3 = client.watch(path, zk::AddWatchMode::Persistent).await.unwrap();

    // Remove shared watch before events should have not effect on existing watchers.
    drop(root_recursive_watcher1);
    drop(path_persistent_watcher1);

    let mut root_recursive_watcher3_changed = root_recursive_watcher3.changed();
    select! {
        biased;
        _ = unsafe { Pin::new_unchecked(&mut root_recursive_watcher3_changed) } => {},
        _ = future::ready(()) => {},
    }
    drop(path_persistent_watcher3);

    // Node creation.
    client.create(path, Default::default(), PERSISTENT_OPEN).await.unwrap();
    let event = root_recursive_watcher.changed().await;
    assert_eq!(event.event_type, zk::EventType::NodeCreated);
    assert_eq!(event.path, path);
    assert_eq!(event, path_recursive_watcher.changed().await);
    assert_eq!(event, path_persistent_watcher.changed().await);

    // Child node creation.
    client.create(child_path, Default::default(), PERSISTENT_OPEN).await.unwrap();
    let event = root_recursive_watcher.changed().await;
    assert_eq!(event.event_type, zk::EventType::NodeCreated);
    assert_eq!(event.path, child_path);
    assert_eq!(event, path_recursive_watcher.changed().await);

    let child_event = path_persistent_watcher.changed().await;
    assert_eq!(child_event.event_type, zk::EventType::NodeChildrenChanged);
    assert_eq!(child_event.path, path);

    // Remove shared watch after events should have not effect on existing watchers.
    drop(root_recursive_watcher2);
    drop(path_persistent_watcher2);

    // Grandchild node creation.
    client.create(grandchild_path, Default::default(), PERSISTENT_OPEN).await.unwrap();
    let event = root_recursive_watcher.changed().await;
    assert_eq!(event.event_type, zk::EventType::NodeCreated);
    assert_eq!(event.path, grandchild_path);
    assert_eq!(event, path_recursive_watcher.changed().await);

    // Grandchild node deletion.
    client.delete(grandchild_path, None).await.unwrap();
    let event = root_recursive_watcher.changed().await;
    assert_eq!(event.event_type, zk::EventType::NodeDeleted);
    assert_eq!(event.path, grandchild_path);
    assert_eq!(event, path_recursive_watcher.changed().await);

    // Child node deletion.
    client.delete(child_path, None).await.unwrap();
    let event = root_recursive_watcher.changed().await;
    assert_eq!(event.event_type, zk::EventType::NodeDeleted);
    assert_eq!(event.path, child_path);
    assert_eq!(event, path_recursive_watcher.changed().await);

    let child_event = path_persistent_watcher.changed().await;
    assert_eq!(child_event.event_type, zk::EventType::NodeChildrenChanged);
    assert_eq!(child_event.path, path);

    // Unrelated node creation.
    client.create(unrelated_path, Default::default(), PERSISTENT_OPEN).await.unwrap();
    let event = root_recursive_watcher.changed().await;
    assert_eq!(event.event_type, zk::EventType::NodeCreated);
    assert_eq!(event.path, unrelated_path);

    // Remove shared watch after events should have not effect on existing watchers.
    drop(root_recursive_watcher3_changed);

    // Node deletion.
    client.delete(path, None).await.unwrap();
    let event = root_recursive_watcher.changed().await;
    assert_eq!(event.event_type, zk::EventType::NodeDeleted);
    assert_eq!(event.path, path);
    assert_eq!(event, path_recursive_watcher.changed().await);
    assert_eq!(event, path_persistent_watcher.changed().await);

    // Node recreation.
    client.create(path, Default::default(), PERSISTENT_OPEN).await.unwrap();
    let event = root_recursive_watcher.changed().await;
    assert_eq!(event.event_type, zk::EventType::NodeCreated);
    assert_eq!(event.path, path);
    assert_eq!(event, path_recursive_watcher.changed().await);
    assert_eq!(event, path_persistent_watcher.changed().await);
}

#[asyncs::test]
#[test_log::test]
async fn test_persistent_watcher_rewatch_on_busy_node() {
    let cluster = Cluster::new().await;
    let client = cluster.client(None).await;
    let writer = cluster.client(None).await;

    let path = "/busy";
    client.create(path, Default::default(), PERSISTENT_OPEN).await.unwrap();
    let _writing = asyncs::spawn(async move { while writer.set_data(path, b"busy", None).await.is_ok() {} }).attach();

    let mut state_watcher = client.state_watcher();
    let mut watcher = client.watch(path, zk::AddWatchMode::Persistent).await.unwrap();
    for _ in 0..100 {
        // Events arriving before the reply of the new watch have no local watcher, so each of them parks
        // one more RemoveWatches for the path behind the in flight AddWatch.
        let watching = client.watch(path, zk::AddWatchMode::Persistent);
        drop(watcher);
        watcher = watching.await.unwrap();
        select! {
            event = watcher.changed() => {
                assert_eq!(event.event_type, zk::EventType::NodeDataChanged);
                assert_eq!(event.path, path);
            },
            _ = Timer::after(Duration::from_secs(5)) => panic!("expect watcher to receive events"),
        }
    }

    select! {
        state = state_watcher.changed() => panic!("expect no state update, but got {state}"),
        _ = Timer::after(Duration::from_millis(10)) => {},
    }
}

#[asyncs::test]
#[test_log::test]
async fn test_watcher_coexist_on_same_path() {
    let cluster = Cluster::new().await;
    let client = cluster.client(None).await;

    let (_, exist_watcher) = client.check_and_watch_stat("/a").await.unwrap();
    let mut persistent_watcher = client.watch("/a", zk::AddWatchMode::Persistent).await.unwrap();
    let mut recursive_watcher = client.watch("/a", zk::AddWatchMode::PersistentRecursive).await.unwrap();

    let (stat, _) = client.create("/a", &[], PERSISTENT_OPEN).await.unwrap();

    let expected = zk::WatchedEvent::new(zk::EventType::NodeCreated, "/a".to_string()).with_zxid(stat.czxid);
    assert_that!(exist_watcher.changed().await).is_equal_to(&expected);
    assert_that!(persistent_watcher.changed().await).is_equal_to(&expected);
    assert_that!(recursive_watcher.changed().await).is_equal_to(&expected);

    let (_, _, data_watcher) = client.get_and_watch_data("/a").await.unwrap();
    let (_, _, child_watcher) = client.get_and_watch_children("/a").await.unwrap();
    let (_, exist_watcher) = client.check_and_watch_stat("/a").await.unwrap();

    let (stat, _) = client.create("/a/b", &[], PERSISTENT_OPEN).await.unwrap();
    let expected = zk::WatchedEvent::new(zk::EventType::NodeChildrenChanged, "/a".to_string()).with_zxid(stat.czxid);
    assert_that!(child_watcher.changed().await).is_equal_to(&expected);
    assert_that!(persistent_watcher.changed().await).is_equal_to(&expected);

    let expected = zk::WatchedEvent::new(zk::EventType::NodeCreated, "/a/b".to_string()).with_zxid(stat.czxid);
    assert_that!(recursive_watcher.changed().await).is_equal_to(&expected);

    let (_, _, child_watcher) = client.get_and_watch_children("/a").await.unwrap();

    client.delete("/a/b", None).await.unwrap();
    let stat = client.check_stat("/a").await.unwrap().unwrap();

    let expected = zk::WatchedEvent::new(zk::EventType::NodeChildrenChanged, "/a".to_string()).with_zxid(stat.pzxid);
    assert_that!(child_watcher.changed().await).is_equal_to(&expected);
    assert_that!(persistent_watcher.changed().await).is_equal_to(&expected);

    let expected = zk::WatchedEvent::new(zk::EventType::NodeDeleted, "/a/b".to_string()).with_zxid(stat.pzxid);
    assert_that!(recursive_watcher.changed().await).is_equal_to(&expected);

    let (_, _, child_watcher) = client.get_and_watch_children("/a").await.unwrap();

    client.delete("/a", None).await.unwrap();
    let stat = client.check_stat("/").await.unwrap().unwrap();
    let expected = zk::WatchedEvent::new(zk::EventType::NodeDeleted, "/a".to_string()).with_zxid(stat.pzxid);
    assert_that!(child_watcher.changed().await).is_equal_to(&expected);
    assert_that!(data_watcher.changed().await).is_equal_to(&expected);
    assert_that!(exist_watcher.changed().await).is_equal_to(&expected);
    assert_that!(persistent_watcher.changed().await).is_equal_to(&expected);
    assert_that!(recursive_watcher.changed().await).is_equal_to(&expected);

    // persistent ones still exist
    let (stat, _) = client.create("/a", &[], PERSISTENT_OPEN).await.unwrap();
    let expected = zk::WatchedEvent::new(zk::EventType::NodeCreated, "/a".to_string()).with_zxid(stat.mzxid);
    assert_that!(persistent_watcher.changed().await).is_equal_to(&expected);
    assert_that!(recursive_watcher.changed().await).is_equal_to(&expected);
}

#[asyncs::test]
#[test_log::test]
async fn test_session_event() {
    let cluster = Cluster::new().await;
    let client = cluster.client(None).await;

    let mut state_watcher = client.state_watcher();

    let (_, oneshot_watcher1) = client.check_and_watch_stat("/").await.unwrap();
    let (_, _, oneshot_watcher2) = client.get_and_watch_data("/").await.unwrap();
    let (_, oneshot_watcher3) = client.list_and_watch_children("/").await.unwrap();
    let (_, _, oneshot_watcher4) = client.get_and_watch_children("/").await.unwrap();

    let mut persistent_watcher = client.watch("/", zk::AddWatchMode::PersistentRecursive).await.unwrap();

    cluster.stop();

    assert_eq!(state_watcher.changed().await, zk::SessionState::Disconnected);
    assert_eq!(state_watcher.changed().await, zk::SessionState::Expired);

    let event = persistent_watcher.changed().await;
    assert_eq!(event.event_type, zk::EventType::Session);
    assert_eq!(event.session_state, zk::SessionState::Disconnected);

    let event = persistent_watcher.changed().await;
    assert_eq!(event.event_type, zk::EventType::Session);
    assert_eq!(event.session_state, zk::SessionState::Expired);
    select! {
        _ = persistent_watcher.changed() => panic!("expect no event after terminal event"),
        _ = Timer::after(Duration::from_millis(10)) => {},
    }

    assert_eq!(event, oneshot_watcher1.changed().await);
    assert_eq!(event, oneshot_watcher2.changed().await);
    assert_eq!(event, oneshot_watcher3.changed().await);
    assert_eq!(event, oneshot_watcher4.changed().await);

    // All operations will get session expired after observing it.
    assert_eq!(client.get_data("/a/no-exist-path").await.unwrap_err(), zk::Error::SessionExpired);
}

#[asyncs::test]
#[test_log::test]
async fn test_session_event_closed() {
    let cluster = Cluster::new().await;
    let client = cluster.client(None).await;

    let (_, _, oneshot_watcher) = client.get_and_watch_data("/").await.unwrap();
    let mut persistent_watcher = client.watch("/", zk::AddWatchMode::PersistentRecursive).await.unwrap();
    drop(client);

    let event = zk::WatchedEvent::new_session(zk::SessionState::Closed);
    assert_eq!(event, persistent_watcher.changed().await);
    select! {
        _ = persistent_watcher.changed() => panic!("expect no event after terminal event"),
        _ = Timer::after(Duration::from_millis(10)) => {},
    }
    assert_eq!(event, oneshot_watcher.changed().await);
}

#[asyncs::test]
#[test_log::test]
async fn test_state_watcher() {
    let cluster = Cluster::new().await;
    let client = cluster.client(None).await;
    let mut state_watcher = client.state_watcher();
    select! {
        default => {},
        _ = state_watcher.changed() => panic!("expect no state update"),
    }
    assert_eq!(zk::SessionState::SyncConnected, state_watcher.state());
    drop(client);
    assert_eq!(zk::SessionState::Closed, state_watcher.changed().await);
    select! {
        _ = state_watcher.changed() => panic!("expect no state update after terminal state"),
        _ = Timer::after(Duration::from_millis(10)) => {},
    }
}

#[asyncs::test]
#[test_log::test]
async fn test_client_drop() {
    let cluster = Cluster::new().await;
    let client = cluster.client(None).await;

    let mut state_watcher = client.state_watcher();
    let session = client.into_session();
    assert_eq!(zk::SessionState::Closed, state_watcher.changed().await);

    cluster.custom_client(None, |connector| connector.with_session(session)).await.unwrap_err();
}

#[asyncs::test]
#[test_log::test]
async fn test_client_expiry_off() {
    // Fixed host port to reconnect after server restart.
    let port = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
    let container = zookeeper_image(Default::default())
        .with_mapped_port(port, testcontainers::core::ContainerPort::Tcp(2181))
        .start()
        .unwrap();
    let endpoint = format!("127.0.0.1:{port}");

    let connector = zk::Client::connector().with_session_timeout(Duration::from_secs(6));
    let client = connector.clone().with_client_expiry(false).connect(&endpoint).await.unwrap();
    let expiring_client = connector.clone().connect(&endpoint).await.unwrap();
    client.create("/ephemeral", b"", &zk::CreateMode::Ephemeral.with_acls(zk::Acls::anyone_all())).await.unwrap();

    let mut state_watcher = client.state_watcher();
    let mut expiring_state_watcher = expiring_client.state_watcher();

    // Server restores sessions after restart, so they survive an outage longer than 7/5 of session
    // timeout unless client expires them.
    container.stop().unwrap();
    expiring_state_watcher.wait(zk::SessionState::Expired, None).await;
    assert_that!(state_watcher.state()).is_equal_to(zk::SessionState::Disconnected);

    container.start().unwrap();
    state_watcher.wait(zk::SessionState::SyncConnected, None).await;
    let stat = client.check_stat("/ephemeral").await.unwrap().unwrap();
    assert_that!(stat.ephemeral_owner).is_equal_to(client.session_id().0);

    // Session expired by server is still reported.
    Timer::after(client.session_timeout() * 2).await;
    assert_that!(connector
        .with_client_expiry(false)
        .with_session(expiring_client.session().clone())
        .connect(&endpoint)
        .await
        .unwrap_err())
    .is_equal_to(zk::Error::SessionExpired);
}

#[asyncs::test]
#[test_log::test]
async fn test_client_expiry_off_client_dropped() {
    let cluster = Cluster::new().await;
    let client = cluster
        .custom_client(None, |connector| {
            connector.with_session_timeout(Duration::from_secs(4)).with_client_expiry(false)
        })
        .await
        .unwrap();
    let mut state_watcher = client.state_watcher();

    cluster.stop();
    assert_that!(state_watcher.changed().await).is_equal_to(zk::SessionState::Disconnected);

    // Client side expiry is off, so session task quits once all clients are dropped.
    drop(client);
    select! {
        state = state_watcher.changed() => assert_that!(state).is_equal_to(zk::SessionState::Closed),
        _ = Timer::after(Duration::from_secs(20)) => panic!("session task keeps running after all clients dropped"),
    }
}

#[asyncs::test]
#[test_log::test]
async fn test_client_detach() {
    let cluster = Cluster::new().await;
    let client = cluster.custom_client(None, |connector| connector.with_detached()).await.unwrap();

    let mut state_watcher = client.state_watcher();
    let session = client.into_session();
    assert_eq!(zk::SessionState::Closed, state_watcher.changed().await);

    cluster.custom_client(None, |connector| connector.with_session(session)).await.unwrap();
}

struct LocalPoolSpawner(futures::executor::LocalSpawner);

impl asyncs::task::Spawn for LocalPoolSpawner {
    fn spawn(&self, task: asyncs::task::Task) {
        use futures::task::SpawnExt;
        self.0.spawn(Box::into_pin(task.future)).unwrap();
    }
}

#[asyncs::test]
#[test_log::test]
async fn test_client_session_task_dropped() {
    let cluster = Cluster::with_options(Default::default(), Some(Encryption::Raw)).await;
    let cluster_addr =
        SocketAddr::new("127.0.0.1".parse().unwrap(), cluster.by_id(1).get_host_port_ipv4(2181).unwrap());
    let forwarder = PortForwarder::new(cluster_addr).await;
    let connect_string = forwarder.local_addr().to_string();
    let interceptor = forwarder.interceptor.clone();

    // Run the session task on a pool that is dropped, as a runtime shutdown would do, while the
    // client lives on.
    let (sender, receiver) = futures::channel::oneshot::channel();
    std::thread::spawn(move || {
        let mut pool = futures::executor::LocalPool::new();
        let spawner = LocalPoolSpawner(pool.spawner());
        let _enter = asyncs::task::enter(&spawner);
        let client = pool.run_until(zk::Client::connector().connect(&connect_string)).unwrap();
        let state_watcher = client.state_watcher();
        interceptor.lock().unwrap().take().unwrap().intercept(ForwardCommand::DropServerPackets);
        let in_flight = client.get_data("/");
        pool.run_until_stalled();
        let queued = client.get_data("/");
        drop(pool);
        sender.send((client, state_watcher, in_flight, queued)).ignore();
    });
    let (client, mut state_watcher, in_flight, queued) = receiver.await.unwrap();

    assert_that!(client.state()).is_equal_to(zk::SessionState::Closed);
    assert_that!(in_flight.await.unwrap_err()).is_equal_to(zk::Error::ClientClosed);
    assert_that!(queued.await.unwrap_err()).is_equal_to(zk::Error::ClientClosed);
    assert_that!(client.get_data("/").await.unwrap_err()).is_equal_to(zk::Error::ClientClosed);
    assert_that!(client.mkdir("/a/b", PERSISTENT_OPEN).await.unwrap_err()).is_equal_to(zk::Error::ClientClosed);
    select! {
        state = state_watcher.changed() => assert_that!(state).is_equal_to(zk::SessionState::Closed),
        _ = Timer::after(Duration::from_secs(5)) => panic!("expect Closed after session task dropped"),
    }
}

#[asyncs::test]
#[test_log::test]
async fn test_static_semi_async_atomic_operations() {
    let cluster = Cluster::new().await;
    let client = cluster.client(None).await;

    let create = client.create("/a", b"a-data", PERSISTENT_OPEN);
    let get_data = client.get_data("/a");

    drop(client);

    let (stat, _) = create.await.unwrap();
    let (data, got_stat) = get_data.await.unwrap();
    assert_that!(data).is_equal_to(b"a-data".to_vec());
    assert_that!(stat).is_equal_to(got_stat);

    let client = cluster.client(None).await;
    let lock = client
        .lock(
            zk::LockPrefix::new_curator("/locks/curator", "lock-").unwrap(),
            b"",
            zk::LockOptions::new(zk::Acls::anyone_all()).with_ancestor_options(CONTAINER_OPEN.clone()).unwrap(),
        )
        .await
        .unwrap();

    let create = lock.create("/l0", b"l0-data", PERSISTENT_OPEN);
    let get_data = lock.client().get_data("/l0");

    drop(lock);
    drop(client);

    let (stat, _) = create.await.unwrap();
    let (data, got_stat) = get_data.await.unwrap();
    assert_that!(data).is_equal_to(b"l0-data".to_vec());
    assert_that!(stat).is_equal_to(got_stat);
}

#[cfg(feature = "sasl-digest-md5")]
#[asyncs::test]
#[test_log::test]
async fn test_sasl_digest_md5() {
    let cluster = Cluster::with_options(
        ClusterOptions {
            volumes: HashMap::from([(
                "/conf/jaas.conf",
                r#"
Server {
    org.apache.zookeeper.server.auth.DigestLoginModule required
    user_client1="password1"
    user_client2="password2";
};
"#,
            )]),
            configs: vec![
                "authProvider.1=org.apache.zookeeper.server.auth.SASLAuthenticationProvider",
                "enforce.auth.enabled=true",
                "enforce.auth.schemes=sasl",
                "sessionRequireClientSASLAuth=true",
            ],
            properties: vec!["-Djava.security.auth.login.config=/conf/jaas.conf"],
            ..Default::default()
        },
        None,
    )
    .await;
    cluster
        .custom_client(None, |connector| {
            let options = zk::SaslOptions::digest_md5("client1", "password1");
            connector.with_sasl(options)
        })
        .await
        .unwrap();
    cluster
        .custom_client(None, |connector| {
            let options = zk::SaslOptions::digest_md5("client2", "password2");
            connector.with_sasl(options)
        })
        .await
        .unwrap();
    let err = cluster
        .custom_client(None, |connector| {
            let options = zk::SaslOptions::digest_md5("client1", "password2");
            connector.with_sasl(options)
        })
        .await
        .unwrap_err();
    assert_eq!(err, zk::Error::AuthFailed);
}

#[allow(dead_code)]
fn generate_ca_cert() -> (Issuer<'static, KeyPair>, Certificate) {
    let mut params = CertificateParams::default();
    params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
    params.distinguished_name.push(rcgen::DnType::CommonName, "ca");
    params.key_usages = vec![
        rcgen::KeyUsagePurpose::KeyCertSign,
        rcgen::KeyUsagePurpose::DigitalSignature,
        rcgen::KeyUsagePurpose::CrlSign,
    ];
    let key = KeyPair::generate().unwrap();
    let ca_cert = params.self_signed(&key).unwrap();
    let ca_issuer = Issuer::from_ca_cert_der(ca_cert.der(), key).unwrap();
    (ca_issuer, ca_cert)
}

#[allow(dead_code)]
fn generate_server_cert(hostname_verification: bool, issuer: &Issuer<'_, KeyPair>) -> (Certificate, KeyPair) {
    let san = if hostname_verification { vec!["127.0.0.1".to_string()] } else { vec![] };
    let mut params = CertificateParams::new(san).unwrap();
    params.key_usages = vec![rcgen::KeyUsagePurpose::DigitalSignature, rcgen::KeyUsagePurpose::KeyEncipherment];
    params.extended_key_usages = vec![rcgen::ExtendedKeyUsagePurpose::ServerAuth];
    params.distinguished_name.push(rcgen::DnType::CommonName, "server");

    let key = KeyPair::generate().unwrap();
    let cert = params.signed_by(&key, issuer).unwrap();
    (cert, key)
}

#[allow(dead_code)]
fn generate_client_cert(cn: &str, issuer: &Issuer<'_, KeyPair>) -> (Certificate, KeyPair) {
    let mut params = CertificateParams::default();
    params.distinguished_name.push(rcgen::DnType::CommonName, cn);
    let key = KeyPair::generate().unwrap();
    let cert = params.signed_by(&key, issuer).unwrap();
    (cert, key)
}

#[cfg(feature = "tls")]
#[asyncs::test]
#[test_log::test]
async fn test_tls_invalid_server_name() {
    let cluster = Cluster::with_options(Default::default(), Some(Encryption::Tls)).await;
    let port = cluster.by_id(1).get_host_port_ipv4(2181).unwrap();

    // "127.1" resolves to 127.0.0.1 but is not a valid tls server name.
    let invalid = format!("tcp+tls://127.1:{port}");
    let err = cluster.connector().with_fail_eagerly().connect(&invalid).await.unwrap_err();
    assert_eq!(err, zk::Error::NoHosts);

    let client = cluster.connector().connect(&format!("{invalid},tcp+tls://127.0.0.1:{port}")).await.unwrap();
    client.list_children("/").await.unwrap();
}

#[cfg(feature = "tls")]
#[asyncs::test]
#[test_log::test]
async fn test_tls() {
    let cluster = Cluster::with_options(Default::default(), Some(Encryption::Tls)).await;
    let client = cluster.client(None).await;
    let children = client.list_children("/").await.unwrap();
    assert_that!(children).contains("zookeeper".to_owned());

    client.create("/a", b"my_data", &zk::CreateMode::Persistent.with_acls(zk::Acls::creator_all())).await.unwrap();

    let client1 = cluster.client(None).await;
    let client2 = cluster.client_x(None).await;
    assert_eq!(client1.get_data("/a").await.unwrap().0, b"my_data".to_vec());
    assert_eq!(client2.get_data("/a").await.unwrap_err(), zk::Error::NoAuth);
}

#[cfg(feature = "tls")]
#[derive(Clone, Default)]
struct WarnLogs(Arc<Mutex<Vec<String>>>);

#[cfg(feature = "tls")]
impl tracing::Subscriber for WarnLogs {
    fn enabled(&self, metadata: &tracing::Metadata<'_>) -> bool {
        *metadata.level() <= tracing::Level::WARN
    }

    fn new_span(&self, _span: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }

    fn record(&self, _span: &tracing::span::Id, _values: &tracing::span::Record<'_>) {}

    fn record_follows_from(&self, _span: &tracing::span::Id, _follows: &tracing::span::Id) {}

    fn event(&self, event: &tracing::Event<'_>) {
        struct Visitor<'a>(&'a mut String);
        impl tracing::field::Visit for Visitor<'_> {
            fn record_debug(&mut self, _field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
                write!(self.0, "{value:?}").unwrap();
            }
        }
        let mut message = String::new();
        event.record(&mut Visitor(&mut message));
        self.0.lock().unwrap().push(message);
    }

    fn enter(&self, _span: &tracing::span::Id) {}

    fn exit(&self, _span: &tracing::span::Id) {}
}

#[cfg(feature = "tls")]
#[asyncs::test]
#[test_log::test]
async fn test_tls_untrusted_server() {
    use tracing::instrument::WithSubscriber;

    let cluster = Cluster::with_options(Default::default(), Some(Encryption::Tls)).await;
    let (_, untrusted_ca) = generate_ca_cert();
    let options = zk::TlsOptions::default().with_pem_ca(&untrusted_ca.pem()).unwrap();
    let logs = WarnLogs::default();
    let err = cluster
        .custom_client(None, |connector| connector.with_tls(options).with_fail_eagerly())
        .with_subscriber(logs.clone())
        .await
        .unwrap_err();
    assert_eq!(err, zk::Error::NoHosts);
    let logs = logs.0.lock().unwrap();
    assert!(
        logs.iter().any(|log| log.contains("invalid peer certificate")),
        "no warning about untrusted server: {logs:?}"
    );
}

trait StateWaiter {
    async fn wait(&mut self, expected: zk::SessionState, timeout: Option<Duration>);
}

impl StateWaiter for zk::StateWatcher {
    async fn wait(&mut self, expected: zk::SessionState, timeout: Option<Duration>) {
        let timeout = timeout.unwrap_or_else(|| Duration::from_secs(60));
        let mut sleep = Timer::after(timeout);
        let mut got = self.state();
        loop {
            if got == expected {
                break;
            } else if got.is_terminated() {
                panic!("expect {expected}, but got terminal state {got}")
            }
            select! {
                state = self.changed() => got = state,
                _ = unsafe { Pin::new_unchecked(&mut sleep) } => panic!("expect {expected}, but still {got} after {}s", timeout.as_secs()),
            }
        }
    }
}

#[cfg(target_os = "linux")]
#[asyncs::test(send = false)]
#[test_log::test]
#[serial_test::serial(network_host)]
async fn test_readonly_plaintext() {
    test_readonly(Encryption::Raw).await
}

#[cfg(feature = "tls")]
#[cfg(target_os = "linux")]
#[asyncs::test(send = false)]
#[test_log::test]
#[serial_test::serial(network_host)]
async fn test_readonly_tls() {
    test_readonly(Encryption::Tls).await
}

#[cfg(target_os = "linux")]
async fn test_readonly(encryption: Encryption) {
    let servers = vec![
        "server.1=localhost:2001:3001:participant;localhost:4001",
        "server.2=localhost:2002:3002:participant;localhost:4002",
        "server.3=localhost:2003:3003:participant;localhost:4003",
    ];
    let cluster = Cluster::with_options(
        ClusterOptions {
            network: Some("host"),
            configs: vec!["localSessionsEnabled=true"],
            properties: vec!["-Dreadonlymode.enabled=true"],
            servers: vec![(1, &servers), (2, &servers), (3, &servers)],
            ..Default::default()
        },
        Some(encryption),
    )
    .await;

    let client = zk::Client::connector()
        .with_readonly(true)
        .connect("localhost:4001,localhost:4002,localhost:4003")
        .await
        .unwrap();

    client.create("/x", b"", PERSISTENT_OPEN).await.unwrap();

    let mut state_watcher = client.state_watcher();
    assert_eq!(state_watcher.state(), zk::SessionState::SyncConnected);

    let mut logs = cluster.logs(3).lines();

    cluster.by_id(1).stop().unwrap();
    cluster.by_id(2).stop().unwrap();

    // Quorum session will expire finally.
    state_watcher.wait(zk::SessionState::Expired, Some(2 * client.session_timeout())).await;

    while let Some(line) = logs.next().map(|l| l.unwrap()) {
        if line.contains("Read-only server started") {
            break;
        }
    }

    let client = zk::Client::connector()
        .with_readonly(true)
        .with_session_timeout(Duration::from_secs(60))
        .connect("localhost:4001,localhost:4002,localhost:4003")
        .await
        .unwrap();
    assert_that!(client.create("/y", b"", PERSISTENT_OPEN).await.unwrap_err()).is_equal_to(zk::Error::NotReadOnly);

    let session = client.session().clone();
    assert_eq!(session.is_readonly(), true);
    assert_that!(zk::Client::connector()
        .with_session(session)
        .connect("localhost:4001")
        .await
        .unwrap_err()
        .to_string())
    .contains("readonly");

    let mut state_watcher = client.state_watcher();
    assert_eq!(state_watcher.state(), zk::SessionState::ConnectedReadOnly);

    cluster.by_id(1).start().unwrap();
    cluster.by_id(2).start().unwrap();

    state_watcher.wait(zk::SessionState::SyncConnected, None).await;
    client.create("/z", b"", PERSISTENT_OPEN).await.unwrap();
}

/// Ideally, we can use user-defiend bridge network or `--link` to connect containers. But
/// testcontainers does not support any of them yet. So fallback to "host" network.
///
/// See:
/// * https://docs.docker.com/network/drivers/bridge/
/// * https://docs.docker.com/network/links/
#[cfg(target_os = "linux")]
#[serial_test::serial(network_host)]
#[asyncs::test(send = false)]
#[test_log::test]
async fn test_update_ensemble() {
    let _cluster = Cluster::with_options(
        ClusterOptions {
            network: Some("host"),
            configs: vec!["reconfigEnabled=true", "standaloneEnabled=false"],
            servers: vec![
                (1, &["server.1=localhost:2001:3001:participant;localhost:4001"]),
                (2, &[
                    "server.1=localhost:2001:3001:participant;localhost:4001",
                    "server.2=localhost:2002:3002:observer;localhost:4002",
                ]),
                (3, &[
                    "server.1=localhost:2001:3001:participant;localhost:4001",
                    "server.3=localhost:2003:3003:observer;localhost:4003",
                ]),
            ],
            ..Default::default()
        },
        None,
    )
    .await;

    let zoo1_client = zk::Client::connect("localhost:4001").await.unwrap();
    let zoo2_client = zk::Client::connect("localhost:4002").await.unwrap();
    let zoo3_client = zk::Client::connect("localhost:4003").await.unwrap();

    zoo1_client.create("/xx", b"xx", PERSISTENT_OPEN).await.unwrap();

    // Assert all three servers reside in same cluster.
    zoo2_client.sync("/").await.unwrap();
    let (data2, _) = zoo2_client.get_data("/xx").await.unwrap();
    assert_eq!(data2, b"xx");

    zoo3_client.sync("/").await.unwrap();
    let (data3, _) = zoo3_client.get_data("/xx").await.unwrap();
    assert_eq!(data3, b"xx");

    let (config_bytes, config_stat) = zoo1_client.get_config().await.unwrap();
    assert_that!(String::from_utf8_lossy(&config_bytes).into_owned()).contains("server.1");
    assert_that!(String::from_utf8_lossy(&config_bytes).into_owned()).does_not_contain("server.2");
    assert_that!(String::from_utf8_lossy(&config_bytes).into_owned()).does_not_contain("server.3");
    let new_ensemble = zk::EnsembleUpdate::New {
        ensemble: vec![
            "server.1=localhost:2001:3001:participant;localhost:4001",
            "server.2=localhost:2002:3002:participant;localhost:4002",
            "server.3=localhost:2003:3003:participant;localhost:4003",
        ]
        .into_iter(),
    };
    zoo1_client.auth("digest", b"super:test").await.unwrap();
    let (new_config_bytes, _) = zoo1_client.update_ensemble(new_ensemble, Some(config_stat.mzxid)).await.unwrap();
    assert_that!(String::from_utf8_lossy(&new_config_bytes).into_owned()).contains("server.1");
    assert_that!(String::from_utf8_lossy(&new_config_bytes).into_owned()).contains("server.2");
    assert_that!(String::from_utf8_lossy(&new_config_bytes).into_owned()).contains("server.3");
}
