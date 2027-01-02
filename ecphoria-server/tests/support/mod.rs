#![allow(dead_code)]

pub mod example_module;
pub mod test_modules;

use ecphoria_server::ecphoria_core::CoreConfig;
use ecphoria_server::ServerConfig;

pub struct Ports {
    pub http: u16,
    pub pg: u16,
    pub grpc: u16,
}

/// A port that was free a moment ago.
pub fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

/// In-memory stores, loopback listeners on pre-picked ports. With `auth`: two keys of tenant `acme`
/// (`k-admin`, `k-read`) and one of no tenant (`k-root`).
pub fn server_config(auth: bool) -> (ServerConfig, Ports) {
    let ports = Ports {
        http: free_port(),
        pg: free_port(),
        grpc: free_port(),
    };
    let mut config = ServerConfig {
        core: CoreConfig::in_memory(),
        ..Default::default()
    };
    config.gateway.listen = format!("127.0.0.1:{}", ports.http);
    config.gateway.pg_listen = format!("127.0.0.1:{}", ports.pg);
    config.gateway.grpc_listen = format!("127.0.0.1:{}", ports.grpc);
    config.gateway.audit_db_path = ":memory:".into();
    if auth {
        config.gateway.auth_enabled = true;
        config.gateway.api_keys = vec![
            "k-admin@acme:admin".into(),
            "k-read@acme:reader".into(),
            "k-root@:admin".into(),
        ];
    }
    (config, ports)
}

pub fn url(ports: &Ports, path: &str) -> String {
    format!("http://127.0.0.1:{}{path}", ports.http)
}

pub async fn refused(port: u16) -> bool {
    tokio::net::TcpStream::connect(("127.0.0.1", port))
        .await
        .is_err()
}
