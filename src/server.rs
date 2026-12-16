/// Implementation of the PostgreSQL server (database) protocol.
/// Here we are pretending to the a Postgres client.
use bytes::{Buf, BufMut, BytesMut};
use fallible_iterator::FallibleIterator;
use log::{debug, error, info, trace, warn};
use lru::LruCache;
use once_cell::sync::Lazy;
use parking_lot::{Mutex, RwLock};
use postgres_protocol::message;
use std::collections::{HashMap, HashSet, VecDeque};
use std::mem;
use std::net::IpAddr;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::SystemTime;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, BufStream};
use tokio::net::TcpStream;
use tokio_rustls::rustls::{pki_types::ServerName, RootCertStore};
use tokio_rustls::{client::TlsStream, TlsConnector};

use crate::config::{get_config, Address, User};
use crate::constants::*;
use crate::dns_cache::{AddrSet, CACHED_RESOLVER};
use crate::errors::{Error, ServerIdentifier};
use crate::messages::BytesMutReader;
use crate::messages::*;
use crate::mirrors::MirroringManager;
use crate::pool::ClientServerMap;
use crate::scram::ScramSha256;
use crate::stats::ServerStats;
use std::io::Write;

use pin_project::pin_project;

#[pin_project(project = SteamInnerProj)]
pub enum StreamInner {
    Plain {
        #[pin]
        stream: TcpStream,
    },
    Tls {
        #[pin]
        stream: TlsStream<TcpStream>,
    },
}

impl AsyncWrite for StreamInner {
    fn poll_write(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> std::task::Poll<Result<usize, std::io::Error>> {
        let this = self.project();
        match this {
            SteamInnerProj::Tls { stream } => stream.poll_write(cx, buf),
            SteamInnerProj::Plain { stream } => stream.poll_write(cx, buf),
        }
    }

    fn poll_flush(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<(), std::io::Error>> {
        let this = self.project();
        match this {
            SteamInnerProj::Tls { stream } => stream.poll_flush(cx),
            SteamInnerProj::Plain { stream } => stream.poll_flush(cx),
        }
    }

    fn poll_shutdown(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<(), std::io::Error>> {
        let this = self.project();
        match this {
            SteamInnerProj::Tls { stream } => stream.poll_shutdown(cx),
            SteamInnerProj::Plain { stream } => stream.poll_shutdown(cx),
        }
    }
}

impl AsyncRead for StreamInner {
    fn poll_read(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        let this = self.project();
        match this {
            SteamInnerProj::Tls { stream } => stream.poll_read(cx, buf),
            SteamInnerProj::Plain { stream } => stream.poll_read(cx, buf),
        }
    }
}

impl StreamInner {
    pub fn try_write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        match self {
            StreamInner::Tls { stream } => {
                let r = stream.get_mut();
                let mut w = r.1.writer();
                w.write(buf)
            }
            StreamInner::Plain { stream } => stream.try_write(buf),
        }
    }
}

#[derive(Copy, Clone)]
struct CleanupState {
    /// If server connection requires RESET ALL before checkin because of set statement
    needs_cleanup_set: bool,

    /// If server connection requires DEALLOCATE ALL before checkin because of prepare statement
    needs_cleanup_prepare: bool,
}

impl CleanupState {
    fn new() -> Self {
        CleanupState {
            needs_cleanup_set: false,
            needs_cleanup_prepare: false,
        }
    }

    fn needs_cleanup(&self) -> bool {
        self.needs_cleanup_set || self.needs_cleanup_prepare
    }

    fn set_true(&mut self) {
        self.needs_cleanup_set = true;
        self.needs_cleanup_prepare = true;
    }

    fn reset(&mut self) {
        self.needs_cleanup_set = false;
        self.needs_cleanup_prepare = false;
    }
}

impl std::fmt::Display for CleanupState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "SET: {}, PREPARE: {}",
            self.needs_cleanup_set, self.needs_cleanup_prepare
        )
    }
}

/// What pgcat knows about the tenant parameter (`identity_tenant_parameter`) on
/// a server connection. Postgres doesn't report custom parameters back to the
/// client, so pgcat keeps track of what it set.
#[derive(Clone, Debug, PartialEq, Eq)]
enum TenantParameter {
    /// Reset by pgcat.
    Unset,

    /// Set by pgcat to this tenant.
    Set(String),

    /// Can't tell: a new connection (a role or database default may set it), a
    /// client checked the connection out, reset the session or sent a statement
    /// that names it, or a transaction in which pgcat set it ended (a ROLLBACK
    /// undoes the SET). pgcat sets or resets it before it's used.
    Unknown,
}

/// The `application_name` pgcat connects to the server with. With
/// `sync_application_name` off, server connections keep it.
pub const PGCAT_APPLICATION_NAME: &str = "pgcat";

static TRACKED_PARAMETERS: Lazy<HashSet<String>> = Lazy::new(|| {
    let mut set = HashSet::new();
    set.insert("client_encoding".to_string());
    set.insert("DateStyle".to_string());
    set.insert("TimeZone".to_string());
    set.insert("standard_conforming_strings".to_string());
    set.insert("application_name".to_string());
    set
});

#[derive(Debug, Clone)]
pub struct ServerParameters {
    parameters: HashMap<String, String>,
}

impl Default for ServerParameters {
    fn default() -> Self {
        Self::new()
    }
}

impl ServerParameters {
    pub fn new() -> Self {
        let mut server_parameters = ServerParameters {
            parameters: HashMap::new(),
        };

        server_parameters.set_param("client_encoding".to_string(), "UTF8".to_string(), false);
        server_parameters.set_param("DateStyle".to_string(), "ISO, MDY".to_string(), false);
        server_parameters.set_param("TimeZone".to_string(), "Etc/UTC".to_string(), false);
        server_parameters.set_param(
            "standard_conforming_strings".to_string(),
            "on".to_string(),
            false,
        );
        server_parameters.set_param(
            "application_name".to_string(),
            PGCAT_APPLICATION_NAME.to_string(),
            false,
        );

        server_parameters
    }

    /// returns true if a tracked parameter was set, false if it was a non-tracked parameter
    /// if startup is false, then then only tracked parameters will be set
    pub fn set_param(&mut self, mut key: String, value: String, startup: bool) {
        // The startup parameter will send uncapitalized keys but parameter status packets will send capitalized keys
        if key == "timezone" {
            key = "TimeZone".to_string();
        } else if key == "datestyle" {
            key = "DateStyle".to_string();
        };

        if TRACKED_PARAMETERS.contains(&key) || startup {
            self.parameters.insert(key, value);
        }
    }

    pub fn set_from_hashmap(&mut self, parameters: &HashMap<String, String>, startup: bool) {
        // iterate through each and call set_param
        for (key, value) in parameters {
            self.set_param(key.to_string(), value.to_string(), startup);
        }
    }

    // Gets the diff of the parameters. Without `sync_application_name`, the
    // client's application_name is never wanted: the server keeps pgcat's, and
    // gets it back if it drifted (a client's `SET application_name`).
    fn compare_params(
        &self,
        incoming_parameters: &ServerParameters,
        sync_application_name: bool,
    ) -> HashMap<String, String> {
        let mut diff = HashMap::new();

        // iterate through tracked parameters
        for key in TRACKED_PARAMETERS.iter() {
            let incoming_value = if key == "application_name" && !sync_application_name {
                Some(PGCAT_APPLICATION_NAME)
            } else {
                incoming_parameters.parameters.get(key).map(String::as_str)
            };
            if let Some(incoming_value) = incoming_value {
                if let Some(value) = self.parameters.get(key) {
                    if value != incoming_value {
                        diff.insert(key.to_string(), incoming_value.to_string());
                    }
                }
            }
        }

        diff
    }

    pub fn get(&self, key: &str) -> Option<&str> {
        self.parameters.get(key).map(String::as_str)
    }

    pub fn get_application_name(&self) -> &String {
        // Can unwrap because we set it in the constructor
        self.parameters.get("application_name").unwrap()
    }

    fn add_parameter_message(key: &str, value: &str, buffer: &mut BytesMut) {
        buffer.put_u8(b'S');

        // 4 is len of i32, the plus for the null terminator
        let len = 4 + key.len() + 1 + value.len() + 1;

        buffer.put_i32(len as i32);

        buffer.put_slice(key.as_bytes());
        buffer.put_u8(0);
        buffer.put_slice(value.as_bytes());
        buffer.put_u8(0);
    }
}

impl From<&ServerParameters> for BytesMut {
    fn from(server_parameters: &ServerParameters) -> Self {
        let mut bytes = BytesMut::new();

        for (key, value) in &server_parameters.parameters {
            ServerParameters::add_parameter_message(key, value, &mut bytes);
        }

        bytes
    }
}

// pub fn compare

/// Server state.
pub struct Server {
    /// Server host, e.g. localhost,
    /// port, e.g. 5432, and role, e.g. primary or replica.
    address: Address,

    /// Server TCP connection.
    stream: BufStream<StreamInner>,

    /// Our server response buffer. We buffer data before we give it to the client.
    buffer: BytesMut,

    /// Server information the server sent us over on startup.
    server_parameters: ServerParameters,

    /// Backend id and secret key used for query cancellation.
    process_id: i32,
    secret_key: i32,

    /// Is the server inside a transaction or idle.
    in_transaction: bool,

    /// Is there more data for the client to read.
    data_available: bool,

    /// Is the server in copy-in or copy-out modes
    in_copy_mode: bool,

    /// Is the server broken? We'll remote it from the pool if so.
    bad: bool,

    /// Set when a client takes this connection and cleared only when
    /// checkin_cleanup() completes. If the client handler exits any other way
    /// (panic, early `?` return, cancellation) the connection may still carry
    /// that client's transaction and session state, so the pool must discard
    /// it rather than hand it to the next client.
    pending_checkin_cleanup: bool,

    /// If server connection requires reset statements before checkin
    cleanup_state: CleanupState,

    /// The last ReadyForQuery said the transaction failed.
    transaction_failed: bool,

    /// The tenant parameter, as far as pgcat knows.
    tenant: TenantParameter,

    /// pgcat set the tenant parameter inside the current transaction.
    tenant_set_in_transaction: bool,

    /// What the last `recv` saw, for the SQL observer: an ErrorResponse, and
    /// the ReadyForQuery status byte.
    reply_error: bool,
    reply_rfq: Option<u8>,
    reply_deallocated_all: bool,
    deallocated_in_batch: bool,

    /// Mapping of clients and servers used for query cancellation.
    client_server_map: ClientServerMap,

    /// Server connected at.
    connected_at: chrono::naive::NaiveDateTime,

    /// Reports various metrics, e.g. data sent & received.
    stats: Arc<ServerStats>,

    /// Application name using the server at the moment.
    application_name: String,

    /// Last time that a successful server send or response happened
    last_activity: SystemTime,

    mirror_manager: Option<MirroringManager>,

    /// Associated addresses used
    addr_set: Option<AddrSet>,

    /// Should clean up dirty connections?
    cleanup_connections: bool,

    /// Log client parameter status changes
    log_client_parameter_status_changes: bool,

    /// Prepared statements
    prepared_statement_cache: Option<LruCache<String, ()>>,

    /// Prepared statement being currently registered on the server.
    registering_prepared_statement: VecDeque<String>,
}

impl Server {
    /// Pretend to be the Postgres client and connect to the server given host, port and credentials.
    /// Perform the authentication and return the server in a ready for query state.
    #[allow(clippy::too_many_arguments)]
    pub async fn startup(
        address: &Address,
        user: &User,
        database: &str,
        client_server_map: ClientServerMap,
        stats: Arc<ServerStats>,
        auth_hash: Arc<RwLock<Option<String>>>,
        cleanup_connections: bool,
        log_client_parameter_status_changes: bool,
        prepared_statement_cache_size: usize,
    ) -> Result<Server, Error> {
        let cached_resolver = CACHED_RESOLVER.load();
        let mut addr_set: Option<AddrSet> = None;

        // If we are caching addresses and hostname is not an IP
        if cached_resolver.enabled() && address.host.parse::<IpAddr>().is_err() {
            debug!("Resolving {}", &address.host);
            addr_set = match cached_resolver.lookup_ip(&address.host).await {
                Ok(ok) => {
                    debug!("Obtained: {:?}", ok);
                    Some(ok)
                }
                Err(err) => {
                    warn!("Error trying to resolve {}, ({:?})", &address.host, err);
                    None
                }
            }
        };

        let mut stream =
            match TcpStream::connect(&format!("{}:{}", &address.host, address.port)).await {
                Ok(stream) => stream,
                Err(err) => {
                    error!("Could not connect to server: {}", err);
                    return Err(Error::SocketError(format!(
                        "Could not connect to server: {}",
                        err
                    )));
                }
            };

        // TCP timeouts.
        configure_socket(&stream);

        let config = get_config();

        let mut stream = if config.general.server_tls {
            // Request a TLS connection
            ssl_request(&mut stream).await?;

            let response = match stream.read_u8().await {
                Ok(response) => response as char,
                Err(err) => {
                    return Err(Error::SocketError(format!(
                        "Server socket error: {:?}",
                        err
                    )))
                }
            };

            match response {
                // Server supports TLS
                'S' => {
                    debug!("Connecting to server using TLS");

                    let root_store = RootCertStore {
                        roots: webpki_roots::TLS_SERVER_ROOTS.to_vec(),
                    };

                    let mut tls_config =
                        rustls::ClientConfig::builder_with_provider(crate::tls::crypto_provider())
                            .with_safe_default_protocol_versions()
                            .map_err(|err| {
                                Error::SocketError(format!("Server TLS error: {:?}", err))
                            })?
                            .with_root_certificates(root_store)
                            .with_no_client_auth();

                    // Equivalent to sslmode=prefer which is fine most places.
                    // If you want verify-full, change `verify_server_certificate` to true.
                    if !config.general.verify_server_certificate {
                        let mut dangerous = tls_config.dangerous();
                        dangerous.set_certificate_verifier(Arc::new(
                            crate::tls::NoCertificateVerification::new(),
                        ));
                    }

                    let connector = TlsConnector::from(Arc::new(tls_config));
                    let stream = match connector
                        .connect(
                            ServerName::try_from(address.host.as_str())
                                .unwrap()
                                .to_owned(),
                            stream,
                        )
                        .await
                    {
                        Ok(stream) => stream,
                        Err(err) => {
                            return Err(Error::SocketError(format!("Server TLS error: {:?}", err)))
                        }
                    };

                    StreamInner::Tls { stream }
                }

                // Server does not support TLS
                'N' => StreamInner::Plain { stream },

                // Something else?
                m => {
                    return Err(Error::SocketError(format!("Unknown message: {}", { m })));
                }
            }
        } else {
            StreamInner::Plain { stream }
        };

        // let (read, write) = split(stream);
        // let (mut read, mut write) = (ReadInner::Plain { stream: read }, WriteInner::Plain { stream: write });

        trace!("Sending StartupMessage");

        // StartupMessage
        let username = match user.server_username {
            Some(ref server_username) => server_username,
            None => &user.username,
        };

        let password = match user.server_password.as_ref() {
            Some(server_password) => Some(server_password),
            None => user.password.as_ref(),
        };

        startup(&mut stream, username, database).await?;

        let mut process_id: i32 = 0;
        let mut secret_key: i32 = 0;
        let server_identifier = ServerIdentifier::new(username, database);

        // We'll be handling multiple packets, but they will all be structured the same.
        // We'll loop here until this exchange is complete.
        let mut scram: Option<ScramSha256> = password.map(|password| ScramSha256::new(password));

        let mut server_parameters = ServerParameters::new();

        loop {
            let code = match stream.read_u8().await {
                Ok(code) => code as char,
                Err(_) => {
                    return Err(Error::ServerStartupError(
                        "message code".into(),
                        server_identifier,
                    ))
                }
            };

            let len = match stream.read_i32().await {
                Ok(len) => len,
                Err(_) => {
                    return Err(Error::ServerStartupError(
                        "message len".into(),
                        server_identifier,
                    ))
                }
            };

            trace!("Message: {}", code);

            match code {
                // Authentication
                'R' => {
                    // Determine which kind of authentication is required, if any.
                    let auth_code = match stream.read_i32().await {
                        Ok(auth_code) => auth_code,
                        Err(_) => {
                            return Err(Error::ServerStartupError(
                                "auth code".into(),
                                server_identifier,
                            ))
                        }
                    };

                    trace!("Auth: {}", auth_code);

                    match auth_code {
                        MD5_ENCRYPTED_PASSWORD => {
                            // The salt is 4 bytes.
                            // See: https://www.postgresql.org/docs/12/protocol-message-formats.html
                            let mut salt = vec![0u8; 4];

                            match stream.read_exact(&mut salt).await {
                                Ok(_) => (),
                                Err(_) => {
                                    return Err(Error::ServerStartupError(
                                        "salt".into(),
                                        server_identifier,
                                    ))
                                }
                            };

                            match password {
                                // Using plaintext password
                                Some(password) => {
                                    md5_password(&mut stream, username, password, &salt[..]).await?
                                }

                                // Using auth passthrough, in this case we should already have a
                                // hash obtained when the pool was validated. If we reach this point
                                // and don't have a hash, we return an error.
                                None => {
                                    let option_hash = (*auth_hash.read()).clone();
                                    match option_hash {
                                        Some(hash) =>
                                            md5_password_with_hash(
                                                &mut stream,
                                                &hash,
                                                &salt[..],
                                            )
                                            .await?,
                                        None => return Err(
                                            Error::ServerAuthError(
                                                "Auth passthrough (auth_query) failed and no user password is set in cleartext".into(),
                                                server_identifier
                                            )
                                        ),
                                    }
                                }
                            }
                        }

                        AUTHENTICATION_SUCCESSFUL => (),

                        SASL => {
                            if scram.is_none() {
                                return Err(Error::ServerAuthError(
                                    "SASL auth required and no password specified. \
                                    Auth passthrough (auth_query) method is currently \
                                    unsupported for SASL auth"
                                        .into(),
                                    server_identifier,
                                ));
                            }

                            debug!("Starting SASL authentication");

                            let sasl_len = (len - 8) as usize;
                            let mut sasl_auth = vec![0u8; sasl_len];

                            match stream.read_exact(&mut sasl_auth).await {
                                Ok(_) => (),
                                Err(_) => {
                                    return Err(Error::ServerStartupError(
                                        "sasl message".into(),
                                        server_identifier,
                                    ))
                                }
                            };

                            let sasl_type = String::from_utf8_lossy(&sasl_auth[..sasl_len - 2]);

                            if sasl_type.contains(SCRAM_SHA_256) {
                                debug!("Using {}", SCRAM_SHA_256);

                                // Generate client message.
                                let sasl_response = scram.as_mut().unwrap().message();

                                // SASLInitialResponse (F)
                                let mut res = BytesMut::new();
                                res.put_u8(b'p');

                                // length + String length + length + length of sasl response
                                res.put_i32(
                                    4 // i32 size
                                        + SCRAM_SHA_256.len() as i32 // length of SASL version string,
                                        + 1 // Null terminator for the SASL version string,
                                        + 4 // i32 size
                                        + sasl_response.len() as i32, // length of SASL response
                                );

                                res.put_slice(format!("{}\0", SCRAM_SHA_256).as_bytes());
                                res.put_i32(sasl_response.len() as i32);
                                res.put(sasl_response);

                                write_all_flush(&mut stream, &res).await?;
                            } else {
                                error!("Unsupported SCRAM version: {}", sasl_type);
                                return Err(Error::ServerError);
                            }
                        }

                        SASL_CONTINUE => {
                            trace!("Continuing SASL");

                            let mut sasl_data = vec![0u8; (len - 8) as usize];

                            match stream.read_exact(&mut sasl_data).await {
                                Ok(_) => (),
                                Err(_) => {
                                    return Err(Error::ServerStartupError(
                                        "sasl cont message".into(),
                                        server_identifier,
                                    ))
                                }
                            };

                            let msg = BytesMut::from(&sasl_data[..]);
                            let sasl_response = scram.as_mut().unwrap().update(&msg)?;

                            // SASLResponse
                            let mut res = BytesMut::new();
                            res.put_u8(b'p');
                            res.put_i32(4 + sasl_response.len() as i32);
                            res.put(sasl_response);

                            write_all_flush(&mut stream, &res).await?;
                        }

                        SASL_FINAL => {
                            trace!("Final SASL");

                            let mut sasl_final = vec![0u8; len as usize - 8];
                            match stream.read_exact(&mut sasl_final).await {
                                Ok(_) => (),
                                Err(_) => {
                                    return Err(Error::ServerStartupError(
                                        "sasl final message".into(),
                                        server_identifier,
                                    ))
                                }
                            };

                            match scram
                                .as_mut()
                                .unwrap()
                                .finish(&BytesMut::from(&sasl_final[..]))
                            {
                                Ok(_) => {
                                    debug!("SASL authentication successful");
                                }

                                Err(err) => {
                                    debug!("SASL authentication failed");
                                    return Err(err);
                                }
                            };
                        }

                        _ => {
                            error!("Unsupported authentication mechanism: {}", auth_code);
                            return Err(Error::ServerError);
                        }
                    }
                }

                // ErrorResponse
                'E' => {
                    let error_code = match stream.read_u8().await {
                        Ok(error_code) => error_code,
                        Err(_) => {
                            return Err(Error::ServerStartupError(
                                "error code message".into(),
                                server_identifier,
                            ))
                        }
                    };

                    trace!("Error: {}", error_code);

                    match error_code {
                        // No error message is present in the message.
                        MESSAGE_TERMINATOR => (),

                        // An error message will be present.
                        _ => {
                            let mut error = vec![0u8; len as usize];

                            match stream.read_exact(&mut error).await {
                                Ok(_) => (),
                                Err(_) => {
                                    return Err(Error::ServerStartupError(
                                        "error message".into(),
                                        server_identifier,
                                    ))
                                }
                            };

                            let fields = match PgErrorMsg::parse(&error) {
                                Ok(f) => f,
                                Err(err) => {
                                    return Err(err);
                                }
                            };
                            trace!("error fields: {}", &fields);
                            error!("server error: {}: {}", fields.severity, fields.message);
                        }
                    };

                    return Err(Error::ServerError);
                }

                // ParameterStatus
                'S' => {
                    let mut bytes = BytesMut::with_capacity(len as usize - 4);
                    bytes.resize(len as usize - mem::size_of::<i32>(), b'0');

                    match stream.read_exact(&mut bytes[..]).await {
                        Ok(_) => (),
                        Err(_) => {
                            return Err(Error::ServerStartupError(
                                "parameter status message".into(),
                                server_identifier,
                            ))
                        }
                    };

                    let key = bytes.read_string().unwrap();
                    let value = bytes.read_string().unwrap();

                    // Save the parameter so we can pass it to the client later.
                    // These can be server_encoding, client_encoding, server timezone, Postgres version,
                    // and many more interesting things we should know about the Postgres server we are talking to.
                    server_parameters.set_param(key, value, true);
                }

                // BackendKeyData
                'K' => {
                    // The frontend must save these values if it wishes to be able to issue CancelRequest messages later.
                    // See: <https://www.postgresql.org/docs/12/protocol-message-formats.html>.
                    process_id = match stream.read_i32().await {
                        Ok(id) => id,
                        Err(_) => {
                            return Err(Error::ServerStartupError(
                                "process id message".into(),
                                server_identifier,
                            ))
                        }
                    };

                    secret_key = match stream.read_i32().await {
                        Ok(id) => id,
                        Err(_) => {
                            return Err(Error::ServerStartupError(
                                "secret key message".into(),
                                server_identifier,
                            ))
                        }
                    };
                }

                // ReadyForQuery
                'Z' => {
                    let mut idle = vec![0u8; len as usize - 4];

                    match stream.read_exact(&mut idle).await {
                        Ok(_) => (),
                        Err(_) => {
                            return Err(Error::ServerStartupError(
                                "transaction status message".into(),
                                server_identifier,
                            ))
                        }
                    };

                    let server = Server {
                        address: address.clone(),
                        stream: BufStream::new(stream),
                        buffer: BytesMut::with_capacity(8196),
                        server_parameters,
                        process_id,
                        secret_key,
                        in_transaction: false,
                        in_copy_mode: false,
                        data_available: false,
                        bad: false,
                        pending_checkin_cleanup: false,
                        cleanup_state: CleanupState::new(),
                        transaction_failed: false,
                        tenant: TenantParameter::Unknown,
                        tenant_set_in_transaction: false,
                        reply_error: false,
                        reply_rfq: None,
                        reply_deallocated_all: false,
                        deallocated_in_batch: false,
                        client_server_map,
                        addr_set,
                        connected_at: chrono::offset::Utc::now().naive_utc(),
                        stats,
                        application_name: "pgcat".to_string(),
                        last_activity: SystemTime::now(),
                        mirror_manager: match address.mirrors.len() {
                            0 => None,
                            _ => Some(MirroringManager::from_addresses(
                                user.clone(),
                                database.to_owned(),
                                address.mirrors.clone(),
                            )),
                        },
                        cleanup_connections,
                        log_client_parameter_status_changes,
                        prepared_statement_cache: match prepared_statement_cache_size {
                            0 => None,
                            _ => Some(LruCache::new(
                                NonZeroUsize::new(prepared_statement_cache_size).unwrap(),
                            )),
                        },
                        registering_prepared_statement: VecDeque::new(),
                    };

                    return Ok(server);
                }

                // We have an unexpected message from the server during this exchange.
                // Means we implemented the protocol wrong or we're not talking to a Postgres server.
                _ => {
                    error!("Unknown code: {}", code);
                    return Err(Error::ProtocolSyncError(format!(
                        "Unknown server code: {}",
                        code
                    )));
                }
            };
        }
    }

    /// Issue a query cancellation request to the server.
    /// Uses a separate connection that's not part of the connection pool.
    pub async fn cancel(
        host: &str,
        port: u16,
        process_id: i32,
        secret_key: i32,
    ) -> Result<(), Error> {
        let mut stream = match TcpStream::connect(&format!("{}:{}", host, port)).await {
            Ok(stream) => stream,
            Err(err) => {
                error!("Could not connect to server: {}", err);
                return Err(Error::SocketError("Error reading cancel message".into()));
            }
        };
        configure_socket(&stream);

        debug!("Sending CancelRequest");

        let mut bytes = BytesMut::with_capacity(16);
        bytes.put_i32(16);
        bytes.put_i32(CANCEL_REQUEST_CODE);
        bytes.put_i32(process_id);
        bytes.put_i32(secret_key);

        write_all_flush(&mut stream, &bytes).await
    }

    /// Send messages to the server from the client.
    pub async fn send(&mut self, messages: &BytesMut) -> Result<(), Error> {
        self.mirror_send(messages);
        self.stats().data_sent(messages.len());

        match write_all_flush(&mut self.stream, messages).await {
            Ok(_) => {
                // Successfully sent to server
                self.last_activity = SystemTime::now();
                Ok(())
            }
            Err(err) => {
                error!(
                    "Terminating server {:?} because of: {:?}",
                    self.address, err
                );
                self.bad = true;
                Err(err)
            }
        }
    }

    /// Whether the last `recv` saw an ErrorResponse, and the ReadyForQuery
    /// status byte it saw, if any.
    pub fn last_reply(&self) -> (bool, Option<u8>) {
        (self.reply_error, self.reply_rfq)
    }

    /// Whether the last `recv` saw `DEALLOCATE ALL` or `DISCARD ALL` complete.
    pub fn last_reply_deallocated_all(&self) -> bool {
        self.reply_deallocated_all
    }

    /// Receive data from the server in response to a client request.
    /// This method must be called multiple times while `self.is_data_available()` is true
    /// in order to receive all data the server has to offer.
    pub async fn recv(
        &mut self,
        mut client_server_parameters: Option<&mut ServerParameters>,
    ) -> Result<BytesMut, Error> {
        self.reply_error = false;
        self.reply_rfq = None;
        self.reply_deallocated_all = false;

        loop {
            let mut message = match read_message(&mut self.stream).await {
                Ok(message) => message,
                Err(err) => {
                    error!(
                        "Terminating server {:?} because of: {:?}",
                        self.address, err
                    );
                    self.bad = true;
                    return Err(err);
                }
            };

            // Buffer the message we'll forward to the client later.
            self.buffer.put(&message[..]);

            let code = message.get_u8() as char;
            let _len = message.get_i32();

            trace!("Message: {}", code);

            if code == 'E' {
                self.reply_error = true;
            }

            match code {
                // ReadyForQuery
                'Z' => {
                    let transaction_state = message.get_u8() as char;
                    self.reply_rfq = Some(transaction_state as u8);

                    match transaction_state {
                        // In transaction.
                        'T' => {
                            self.in_transaction = true;
                            self.transaction_failed = false;
                        }

                        // Idle, transaction over.
                        'I' => {
                            self.in_transaction = false;
                            self.transaction_failed = false;

                            // Committed or rolled back: pgcat can't tell which.
                            if self.tenant_set_in_transaction {
                                self.tenant_set_in_transaction = false;
                                self.tenant = TenantParameter::Unknown;
                            }
                        }

                        // Some error occurred, the transaction was rolled back.
                        'E' => {
                            self.in_transaction = true;
                            self.transaction_failed = true;
                        }

                        // Something totally unexpected, this is not a Postgres server we know.
                        _ => {
                            self.bad = true;
                            return Err(Error::ProtocolSyncError(format!(
                                "Unknown transaction state: {}",
                                transaction_state
                            )));
                        }
                    };

                    // There is no more data available from the server.
                    self.deallocated_in_batch = false;
                    self.data_available = false;
                    break;
                }

                // ErrorResponse
                'E' => {
                    if self.in_copy_mode {
                        self.in_copy_mode = false;
                    }

                    // Remove the prepared statement from the cache, it has a syntax error or something else bad happened.
                    if let Some(prepared_stmt_name) =
                        self.registering_prepared_statement.pop_front()
                    {
                        if let Some(ref mut cache) = self.prepared_statement_cache {
                            if let Some(_removed) = cache.pop(&prepared_stmt_name) {
                                debug!(
                                    "Removed {} from prepared statement cache",
                                    prepared_stmt_name
                                );
                            } else {
                                // Shouldn't happen.
                                debug!("Prepared statement {} was not cached", prepared_stmt_name);
                            }
                        }
                    }

                    if self.prepared_statement_cache.is_some() {
                        let error_message = PgErrorMsg::parse(&message)?;
                        if error_message.message == "cached plan must not change result type" {
                            warn!("Server {:?} changed schema, dropping connection to clean up prepared statements", self.address);
                            // This will still result in an error to the client, but this server connection will drop all cached prepared statements
                            // so that any new queries will be re-prepared
                            // TODO: Other ideas to solve errors when there are DDL changes after a statement has been prepared
                            //  - Recreate entire connection pool to force recreation of all server connections
                            //  - Clear the ConnectionPool's statement cache so that new statement names are generated
                            //  - Implement a retry (re-prepare) so the client doesn't see an error
                            self.cleanup_state.needs_cleanup_prepare = true;
                        }
                    }
                }

                // CommandComplete
                'C' => {
                    if self.in_copy_mode {
                        self.in_copy_mode = false;
                    }

                    match message.read_string() {
                        Ok(command) => {
                            // Non-exhaustive list of commands that are likely to change session variables/resources
                            // which can leak between clients. This is a best effort to block bad clients
                            // from poisoning a transaction-mode pool by setting inappropriate session variables
                            match command.as_str() {
                                "SET" => {
                                    // We don't detect set statements in transactions
                                    // No great way to differentiate between set and set local
                                    // As a result, we will miss cases when set statements are used in transactions
                                    // This will reduce amount of reset statements sent
                                    if !self.in_transaction {
                                        debug!("Server connection marked for clean up");
                                        self.cleanup_state.needs_cleanup_set = true;
                                    }
                                }

                                "PREPARE" => {
                                    debug!("Server connection marked for clean up");
                                    self.cleanup_state.needs_cleanup_prepare = true;
                                }

                                // ROLLBACK TO SAVEPOINT undoes a SET made after the
                                // savepoint, the tenant parameter's included.
                                "ROLLBACK" if self.tenant_set_in_transaction => {
                                    self.tenant = TenantParameter::Unknown;
                                }

                                // DEALLOCATE ALL and DISCARD ALL drop every prepared statement
                                // on this server connection, so clear the cache to stay in sync
                                // with Postgres and signal the client to drop its statement map.
                                "DEALLOCATE ALL" => {
                                    self.clear_prepared_statement_cache();
                                    self.reply_deallocated_all = true;
                                    self.deallocated_in_batch = true;
                                }

                                // RESET ALL resets the tenant parameter however it was sent.
                                // A RESET of another parameter costs a SET.
                                "RESET" => {
                                    self.tenant = TenantParameter::Unknown;
                                }

                                "DISCARD ALL" => {
                                    self.tenant = TenantParameter::Unknown;
                                    self.clear_prepared_statement_cache();
                                    self.reply_deallocated_all = true;
                                    self.deallocated_in_batch = true;
                                }
                                _ => (),
                            }
                        }

                        Err(err) => {
                            warn!("Encountered an error while parsing CommandTag {}", err);
                        }
                    }
                }

                'S' => {
                    let key = message.read_string().unwrap();
                    let value = message.read_string().unwrap();

                    if let Some(client_server_parameters) = client_server_parameters.as_mut() {
                        client_server_parameters.set_param(key.clone(), value.clone(), false);
                        if self.log_client_parameter_status_changes {
                            info!("Client parameter status change: {} = {}", key, value)
                        }
                    }

                    self.server_parameters.set_param(key, value, false);
                }

                // DataRow
                'D' => {
                    // More data is available after this message, this is not the end of the reply.
                    self.data_available = true;

                    // Don't flush yet, the more we buffer, the faster this goes...up to a limit.
                    if self.buffer.len() >= 8196 {
                        break;
                    }
                }

                // CopyInResponse: copy is starting from client to server.
                // The server sends nothing more until the client's data, even
                // if a DataRow earlier in this reply said there was more.
                'G' => {
                    self.in_copy_mode = true;
                    self.data_available = false;
                    break;
                }

                // CopyOutResponse: copy is starting from the server to the client.
                'H' => {
                    self.in_copy_mode = true;
                    self.data_available = true;
                    break;
                }

                // CopyData
                'd' => {
                    // Don't flush yet, buffer until we reach limit
                    if self.buffer.len() >= 8196 {
                        break;
                    }
                }

                // CopyDone
                // Buffer until ReadyForQuery shows up, so don't exit the loop yet.
                'c' => (),

                // Parse complete successfully
                '1' => {
                    if let Some(prepared_stmt_name) =
                        self.registering_prepared_statement.pop_front()
                    {
                        if self.deallocated_in_batch {
                            if let Some(ref mut cache) = self.prepared_statement_cache {
                                if cache.put(prepared_stmt_name, ()).is_none() {
                                    self.stats.prepared_cache_add();
                                }
                            }
                        }
                    }
                }

                // Anything else, e.g. errors, notices, etc.
                // Keep buffering until ReadyForQuery shows up.
                _ => (),
            };
        }

        let bytes = self.buffer.clone();

        // Keep track of how much data we got from the server for stats.
        self.stats().data_received(bytes.len());

        // Clear the buffer for next query.
        self.buffer.clear();

        // Successfully received data from server
        self.last_activity = SystemTime::now();

        // Pass the data back to the client.
        Ok(bytes)
    }

    // Determines if the server already has a prepared statement with the given name
    // Increments the prepared statement cache hit counter
    pub fn has_prepared_statement(&mut self, name: &str) -> bool {
        let cache = match &mut self.prepared_statement_cache {
            Some(cache) => cache,
            None => return false,
        };

        let has_it = cache.get(name).is_some();
        if has_it {
            self.stats.prepared_cache_hit();
        } else {
            self.stats.prepared_cache_miss();
        }

        has_it
    }

    fn add_prepared_statement_to_cache(&mut self, name: &str) -> Option<String> {
        let cache = match &mut self.prepared_statement_cache {
            Some(cache) => cache,
            None => return None,
        };

        self.stats.prepared_cache_add();

        // If we evict something, we need to close it on the server
        if let Some((evicted_name, _)) = cache.push(name.to_string(), ()) {
            if evicted_name != name {
                debug!(
                    "Evicted prepared statement {} from cache, replaced with {}",
                    evicted_name, name
                );
                return Some(evicted_name);
            }
        };

        None
    }

    fn remove_prepared_statement_from_cache(&mut self, name: &str) {
        let cache = match &mut self.prepared_statement_cache {
            Some(cache) => cache,
            None => return,
        };

        self.stats.prepared_cache_remove();
        cache.pop(name);
    }

    fn clear_prepared_statement_cache(&mut self) {
        if let Some(cache) = &mut self.prepared_statement_cache {
            cache.clear();
            self.stats.prepared_cache_clear();
        }
    }

    pub async fn register_prepared_statement(
        &mut self,
        parse: &Parse,
        should_send_parse_to_server: bool,
    ) -> Result<(), Error> {
        if !self.has_prepared_statement(&parse.name) {
            self.registering_prepared_statement
                .push_back(parse.name.clone());

            let mut bytes = BytesMut::new();

            if should_send_parse_to_server {
                let parse_bytes: BytesMut = parse.try_into()?;
                bytes.extend_from_slice(&parse_bytes);
            }

            // If we evict something, we need to close it on the server
            // We do this by adding it to the messages we're sending to the server before the sync
            if let Some(evicted_name) = self.add_prepared_statement_to_cache(&parse.name) {
                self.remove_prepared_statement_from_cache(&evicted_name);
                let close_bytes: BytesMut = Close::new(&evicted_name).try_into()?;
                bytes.extend_from_slice(&close_bytes);
            };

            // If we have a parse or close we need to send to the server, send them and sync
            if !bytes.is_empty() {
                bytes.extend_from_slice(&sync());

                self.send(&bytes).await?;

                loop {
                    self.recv(None).await?;

                    if !self.is_data_available() {
                        break;
                    }
                }
            }
        };

        // If it's not there, something went bad, I'm guessing bad syntax or permissions error
        // on the server.
        if !self.has_prepared_statement(&parse.name) {
            Err(Error::PreparedStatementError)
        } else {
            Ok(())
        }
    }

    /// If the server is still inside a transaction.
    /// If the client disconnects while the server is in a transaction, we will clean it up.
    pub fn in_transaction(&self) -> bool {
        debug!("Server in transaction: {}", self.in_transaction);
        self.in_transaction
    }

    /// The transaction status as a ReadyForQuery reports it: `I` idle, `T` in a
    /// transaction, `E` in a failed one.
    pub fn transaction_status(&self) -> u8 {
        match (self.in_transaction, self.transaction_failed) {
            (false, _) => b'I',
            (true, false) => b'T',
            (true, true) => b'E',
        }
    }

    /// pgcat refused one of the client's statements inside its transaction: fail
    /// the transaction on the server too, as Postgres would have, so the rest of
    /// it can't commit. The client can only roll it back.
    pub async fn fail_transaction(&mut self) -> Result<(), Error> {
        if !self.in_transaction || self.transaction_failed {
            return Ok(());
        }
        // A connection marked bad isn't used again: its transaction is lost.
        if self.bad {
            self.transaction_failed = true;
            return Ok(());
        }

        self.run_statement(
            "SELECT 'pgcat refused a statement in this transaction'::pg_catalog.int4",
        )
        .await?;

        if !self.transaction_failed {
            self.mark_bad("could not fail the transaction of a refused statement");
            return Err(Error::ServerError);
        }
        Ok(())
    }

    /// A connection marked bad won't be used again: the transaction pgcat
    /// opened on it is gone with it, as far as the client is concerned.
    pub fn forget_transaction(&mut self) {
        if self.bad {
            self.in_transaction = false;
            self.transaction_failed = false;
        }
    }

    /// Currently copying data from client to server or vice-versa.
    pub fn in_copy_mode(&self) -> bool {
        self.in_copy_mode
    }

    /// We don't buffer all of server responses, e.g. COPY OUT produces too much data.
    /// The client is responsible to call `self.recv()` while this method returns true.
    pub fn is_data_available(&self) -> bool {
        self.data_available
    }

    /// Server & client are out of sync, we must discard this connection.
    /// This happens with clients that misbehave.
    pub fn is_bad(&self) -> bool {
        if self.bad {
            return self.bad;
        };
        let cached_resolver = CACHED_RESOLVER.load();
        if cached_resolver.enabled() {
            if let Some(addr_set) = &self.addr_set {
                if cached_resolver.has_changed(self.address.host.as_str(), addr_set) {
                    warn!(
                        "DNS changed for {}, it was {:?}. Dropping server connection.",
                        self.address.host.as_str(),
                        addr_set
                    );
                    return true;
                }
            }
        }
        false
    }

    /// Get server startup information to forward it to the client.
    pub fn server_parameters(&self) -> ServerParameters {
        self.server_parameters.clone()
    }

    pub async fn sync_parameters(
        &mut self,
        parameters: &ServerParameters,
        sync_application_name: bool,
    ) -> Result<(), Error> {
        let parameter_diff = self
            .server_parameters
            .compare_params(parameters, sync_application_name);

        if parameter_diff.is_empty() {
            return Ok(());
        }

        let mut query = String::from("");

        for (key, value) in parameter_diff {
            // Strip surrounding single quotes if present to avoid double-quoting
            // (e.g. some clients send values like 'utf-8' which would become ''utf-8'')
            let trimmed = value.trim_matches('\'');
            // Escape internal single quotes per SQL standard
            let escaped = trimmed.replace('\'', "''");
            query.push_str(&format!("SET {} TO '{}';", key, escaped));
        }

        let res = self.query(&query).await;

        self.cleanup_state.reset();

        res
    }

    /// Make the tenant parameter hold `tenant`, or nothing, unless pgcat knows it
    /// already does. Called before a client's statements are sent, so the
    /// connection carries the client's tenant only while the client has it.
    pub async fn sync_tenant(
        &mut self,
        parameter: &str,
        tenant: Option<&str>,
    ) -> Result<(), Error> {
        let wanted = match tenant {
            Some(tenant) => TenantParameter::Set(tenant.to_string()),
            None => TenantParameter::Unset,
        };

        if self.tenant == wanted {
            return Ok(());
        }

        // Nothing runs in a failed transaction, SET included. The client can only
        // end it, and the parameter is set again before its next statement.
        if self.transaction_failed {
            self.tenant = TenantParameter::Unknown;
            return Ok(());
        }

        // Both were validated (`valid_tenant_parameter`, `valid_tenant`), so they
        // can go in the statement as they are.
        let query = match tenant {
            Some(tenant) => format!("SET {} TO '{}'", parameter, tenant),
            None => format!("RESET {}", parameter),
        };

        // This isn't the client changing the session: keep the cleanup state.
        let cleanup_state = self.cleanup_state;
        let result = self.query_checked(&query).await;
        self.cleanup_state = cleanup_state;

        match result {
            Ok(()) => {
                self.tenant = wanted;
                if self.in_transaction {
                    self.tenant_set_in_transaction = true;
                }
                Ok(())
            }
            Err(err) => {
                self.tenant = TenantParameter::Unknown;
                self.mark_bad("failed to set the tenant parameter");
                Err(err)
            }
        }
    }

    /// A client statement may change the tenant parameter: set it again before
    /// it's used.
    pub fn forget_tenant(&mut self) {
        self.tenant = TenantParameter::Unknown;
    }

    /// Run a statement and fail if the server answers with an error. The query
    /// isn't logged.
    pub(crate) async fn query_checked(&mut self, query: &str) -> Result<(), Error> {
        match self.run_statement(query).await? {
            Some(_) => Err(Error::ServerError),
            None => Ok(()),
        }
    }

    /// Run a statement; the server's ErrorResponse if it failed. The query isn't
    /// logged.
    pub(crate) async fn run_statement(&mut self, query: &str) -> Result<Option<BytesMut>, Error> {
        self.send(&simple_query(query)).await?;

        let mut error = None;
        loop {
            let response = self.recv(None).await?;
            for message in split_messages(&response)? {
                if message.first() == Some(&b'E') && error.is_none() {
                    error = Some(message);
                }
            }

            if !self.data_available {
                break;
            }
        }

        Ok(error)
    }

    /// Indicate that this server connection cannot be re-used and must be discarded.
    pub fn mark_bad(&mut self, reason: &str) {
        error!("Server {:?} marked bad, reason: {}", self.address, reason);
        self.bad = true;
    }

    /// Claim this server as mine for the purposes of query cancellation.
    pub fn claim(&mut self, process_id: i32, secret_key: i32) {
        let mut guard = self.client_server_map.lock();
        guard.insert(
            (process_id, secret_key),
            (
                self.process_id,
                self.secret_key,
                self.address.host.clone(),
                self.address.port,
            ),
        );
    }

    /// Execute an arbitrary query against the server.
    /// It will use the simple query protocol.
    /// Result will not be returned, so this is useful for things like `SET` or `ROLLBACK`.
    pub async fn query(&mut self, query: &str) -> Result<(), Error> {
        debug!("Running `{}` on server {:?}", query, self.address);

        let query = simple_query(query);

        self.send(&query).await?;

        loop {
            let _ = self.recv(None).await?;

            if !self.data_available {
                break;
            }
        }

        Ok(())
    }

    /// Perform any necessary cleanup before putting the server
    /// connection back in the pool
    pub async fn checkin_cleanup(&mut self) -> Result<(), Error> {
        // The client left mid-COPY: the server reads the next client's
        // messages as COPY data, or as a protocol violation.
        if self.in_copy_mode() {
            self.mark_bad("returned while still in copy mode");
            return Ok(());
        }

        // Client disconnected with an open transaction on the server connection.
        // Pgbouncer behavior is to close the server connection but that can cause
        // server connection thrashing if clients repeatedly do this.
        // Instead, we ROLLBACK that transaction before putting the connection back in the pool
        if self.in_transaction() {
            warn!(target: "pgcat::server::cleanup", "Server returned while still in transaction, rolling back transaction");
            self.query("ROLLBACK").await?;
        }

        // Client disconnected but it performed session-altering operations such as
        // SET statement_timeout to 1 or create a prepared statement. We clear that
        // to avoid leaking state between clients. For performance reasons we only
        // send `RESET ALL` if we think the session is altered instead of just sending
        // it before each checkin.
        if self.cleanup_state.needs_cleanup() && self.cleanup_connections {
            info!(target: "pgcat::server::cleanup", "Server returned with session state altered, discarding state ({}) for application {}", self.cleanup_state, self.application_name);
            let mut reset_string = String::from("RESET ROLE;");

            if self.cleanup_state.needs_cleanup_set {
                reset_string.push_str("RESET ALL;");
            };

            if self.cleanup_state.needs_cleanup_prepare {
                reset_string.push_str("DEALLOCATE ALL;");
                // Since we deallocated all prepared statements, we need to clear the cache
                self.clear_prepared_statement_cache();
            };

            self.query(&reset_string).await?;
            self.cleanup_state.reset();
            self.tenant = TenantParameter::Unknown;
        }

        // A ROLLBACK that did not leave the server idle leaves state we cannot
        // clear from here. The connection must not be reused.
        if self.in_transaction() || self.in_copy_mode() {
            self.mark_bad("server still in transaction or copy mode after checkin cleanup");
            return Ok(());
        }

        self.pending_checkin_cleanup = false;

        Ok(())
    }

    /// Called when a client takes this connection from the pool. Until
    /// checkin_cleanup() succeeds, the pool treats the connection as broken.
    pub fn mark_checked_out(&mut self) {
        self.pending_checkin_cleanup = true;
    }

    /// The last client to hold this connection did not finish checkin_cleanup().
    pub fn pending_checkin_cleanup(&self) -> bool {
        self.pending_checkin_cleanup
    }

    /// get Server stats
    pub fn stats(&self) -> Arc<ServerStats> {
        self.stats.clone()
    }

    /// Get the servers address.
    #[allow(dead_code)]
    pub fn address(&self) -> Address {
        self.address.clone()
    }

    // Get server's latest response timestamp
    pub fn last_activity(&self) -> SystemTime {
        self.last_activity
    }

    // Marks a connection as needing cleanup at checkin
    pub fn mark_dirty(&mut self) {
        self.cleanup_state.set_true();
    }

    pub fn mirror_send(&mut self, bytes: &BytesMut) {
        if let Some(manager) = self.mirror_manager.as_mut() {
            manager.send(bytes)
        }
    }

    pub fn mirror_disconnect(&mut self) {
        if let Some(manager) = self.mirror_manager.as_mut() {
            manager.disconnect()
        }
    }

    // This is so we can execute out of band queries to the server.
    // The connection will be opened, the query executed and closed.
    pub async fn exec_simple_query(
        address: &Address,
        user: &User,
        query: &str,
    ) -> Result<Vec<String>, Error> {
        let client_server_map: ClientServerMap = Arc::new(Mutex::new(HashMap::new()));

        debug!("Connecting to server to obtain auth hashes.");
        let mut server = Server::startup(
            address,
            user,
            &address.database,
            client_server_map,
            Arc::new(ServerStats::default()),
            Arc::new(RwLock::new(None)),
            true,
            false,
            0,
        )
        .await?;
        debug!("Connected!, sending query.");
        server.send(&simple_query(query)).await?;
        let mut message = server.recv(None).await?;

        parse_query_message(&mut message).await
    }
}

async fn parse_query_message(message: &mut BytesMut) -> Result<Vec<String>, Error> {
    let mut pair = Vec::<String>::new();
    match message::backend::Message::parse(message) {
        Ok(Some(message::backend::Message::RowDescription(_description))) => {}
        Ok(Some(message::backend::Message::ErrorResponse(err))) => {
            return Err(Error::ProtocolSyncError(format!(
                "Protocol error parsing response. Err: {:?}",
                err.fields()
                    .iterator()
                    .fold(String::default(), |acc, element| acc
                        + element.unwrap().value())
            )))
        }
        Ok(_) => {
            return Err(Error::ProtocolSyncError(
                "Protocol error, expected Row Description.".to_string(),
            ))
        }
        Err(err) => {
            return Err(Error::ProtocolSyncError(format!(
                "Protocol error parsing response. Err: {:?}",
                err
            )))
        }
    }

    while !message.is_empty() {
        match message::backend::Message::parse(message) {
            Ok(postgres_message) => {
                match postgres_message {
                    Some(message::backend::Message::DataRow(data)) => {
                        let buf = data.buffer();
                        trace!("Data: {:?}", buf);

                        for item in data.ranges().iterator() {
                            match item.as_ref() {
                                Ok(range) => match range {
                                    Some(range) => {
                                        pair.push(String::from_utf8_lossy(&buf[range.clone()]).to_string());
                                    }
                                    None => return Err(Error::ProtocolSyncError(String::from(
                                        "Data expected while receiving query auth data, found nothing.",
                                    ))),
                                },
                                Err(err) => {
                                    return Err(Error::ProtocolSyncError(format!(
                                        "Data error, err: {:?}",
                                        err
                                    )))
                                }
                            }
                        }
                    }
                    Some(message::backend::Message::CommandComplete(_)) => {}
                    Some(message::backend::Message::ReadyForQuery(_)) => {}
                    _ => {
                        return Err(Error::ProtocolSyncError(
                            "Unexpected message while receiving auth query data.".to_string(),
                        ))
                    }
                }
            }
            Err(err) => {
                return Err(Error::ProtocolSyncError(format!(
                    "Parse error, err: {:?}",
                    err
                )))
            }
        };
    }
    Ok(pair)
}

impl Drop for Server {
    /// Try to do a clean shut down. Best effort because
    /// the socket is in non-blocking mode, so it may not be ready
    /// for a write.
    fn drop(&mut self) {
        self.mirror_disconnect();

        // Update statistics
        self.stats.disconnect();

        let mut bytes = BytesMut::with_capacity(5);
        bytes.put_u8(b'X');
        bytes.put_i32(4);

        match self.stream.get_mut().try_write(&bytes) {
            Ok(5) => (),
            _ => debug!("Dirty shutdown"),
        };

        let now = chrono::offset::Utc::now().naive_utc();
        let duration = now - self.connected_at;

        let message = if self.bad {
            "Server connection terminated"
        } else {
            "Server connection closed"
        };

        info!(
            "{} {:?}, session duration: {}",
            message,
            self.address,
            crate::format_duration(&duration)
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // ==================== CleanupState Tests ====================

    #[test]
    fn test_cleanup_state_new() {
        let state = CleanupState::new();
        assert!(!state.needs_cleanup_set);
        assert!(!state.needs_cleanup_prepare);
        assert!(!state.needs_cleanup());
    }

    #[test]
    fn test_cleanup_state_set_true() {
        let mut state = CleanupState::new();
        state.set_true();
        assert!(state.needs_cleanup_set);
        assert!(state.needs_cleanup_prepare);
        assert!(state.needs_cleanup());
    }

    #[test]
    fn test_cleanup_state_reset() {
        let mut state = CleanupState::new();
        state.set_true();
        assert!(state.needs_cleanup());

        state.reset();
        assert!(!state.needs_cleanup_set);
        assert!(!state.needs_cleanup_prepare);
        assert!(!state.needs_cleanup());
    }

    #[test]
    fn test_cleanup_state_partial_cleanup() {
        let mut state = CleanupState::new();

        state.needs_cleanup_set = true;
        assert!(state.needs_cleanup());

        state.needs_cleanup_set = false;
        state.needs_cleanup_prepare = true;
        assert!(state.needs_cleanup());
    }

    #[test]
    fn test_cleanup_state_display() {
        let mut state = CleanupState::new();
        let display = format!("{}", state);
        assert_eq!(display, "SET: false, PREPARE: false");

        state.set_true();
        let display = format!("{}", state);
        assert_eq!(display, "SET: true, PREPARE: true");
    }

    #[test]
    fn test_cleanup_state_copy() {
        let mut state = CleanupState::new();
        state.set_true();

        let copied = state;
        assert!(copied.needs_cleanup_set);
        assert!(copied.needs_cleanup_prepare);
    }

    // ==================== ServerParameters Tests ====================

    #[test]
    fn test_server_parameters_new() {
        let params = ServerParameters::new();

        // Check default parameters
        assert_eq!(
            params.parameters.get("client_encoding"),
            Some(&"UTF8".to_string())
        );
        assert_eq!(
            params.parameters.get("DateStyle"),
            Some(&"ISO, MDY".to_string())
        );
        assert_eq!(
            params.parameters.get("TimeZone"),
            Some(&"Etc/UTC".to_string())
        );
        assert_eq!(
            params.parameters.get("standard_conforming_strings"),
            Some(&"on".to_string())
        );
        assert_eq!(
            params.parameters.get("application_name"),
            Some(&"pgcat".to_string())
        );
    }

    #[test]
    fn test_server_parameters_default() {
        let params = ServerParameters::default();
        assert_eq!(
            params.parameters.get("application_name"),
            Some(&"pgcat".to_string())
        );
    }

    #[test]
    fn test_server_parameters_set_tracked_param() {
        let mut params = ServerParameters::new();
        params.set_param("client_encoding".to_string(), "LATIN1".to_string(), false);
        assert_eq!(
            params.parameters.get("client_encoding"),
            Some(&"LATIN1".to_string())
        );
    }

    #[test]
    fn test_server_parameters_set_untracked_param_not_startup() {
        let mut params = ServerParameters::new();
        let original_len = params.parameters.len();

        // Untracked parameters should NOT be added when startup is false
        params.set_param("custom_param".to_string(), "value".to_string(), false);
        assert_eq!(params.parameters.len(), original_len);
        assert!(params.parameters.get("custom_param").is_none());
    }

    #[test]
    fn test_server_parameters_set_untracked_param_during_startup() {
        let mut params = ServerParameters::new();

        // Untracked parameters SHOULD be added when startup is true
        params.set_param("custom_param".to_string(), "value".to_string(), true);
        assert_eq!(
            params.parameters.get("custom_param"),
            Some(&"value".to_string())
        );
    }

    #[test]
    fn test_server_parameters_timezone_normalization() {
        let mut params = ServerParameters::new();

        // "timezone" should be normalized to "TimeZone"
        params.set_param(
            "timezone".to_string(),
            "America/New_York".to_string(),
            false,
        );
        assert_eq!(
            params.parameters.get("TimeZone"),
            Some(&"America/New_York".to_string())
        );
    }

    #[test]
    fn test_server_parameters_datestyle_normalization() {
        let mut params = ServerParameters::new();

        // "datestyle" should be normalized to "DateStyle"
        params.set_param("datestyle".to_string(), "German".to_string(), false);
        assert_eq!(
            params.parameters.get("DateStyle"),
            Some(&"German".to_string())
        );
    }

    #[test]
    fn test_server_parameters_set_from_hashmap() {
        let mut params = ServerParameters::new();
        let mut map = HashMap::new();
        map.insert("client_encoding".to_string(), "UTF16".to_string());
        map.insert("application_name".to_string(), "test_app".to_string());

        params.set_from_hashmap(&map, false);

        assert_eq!(
            params.parameters.get("client_encoding"),
            Some(&"UTF16".to_string())
        );
        assert_eq!(
            params.parameters.get("application_name"),
            Some(&"test_app".to_string())
        );
    }

    #[test]
    fn test_server_parameters_get_application_name() {
        let mut params = ServerParameters::new();
        assert_eq!(params.get_application_name(), "pgcat");

        params.set_param("application_name".to_string(), "my_app".to_string(), false);
        assert_eq!(params.get_application_name(), "my_app");
    }

    #[test]
    fn test_server_parameters_compare_params_no_diff() {
        let params1 = ServerParameters::new();
        let params2 = ServerParameters::new();

        let diff = params1.compare_params(&params2, true);
        assert!(diff.is_empty());
    }

    #[test]
    fn test_server_parameters_compare_params_with_diff() {
        let params1 = ServerParameters::new();
        let mut params2 = ServerParameters::new();
        params2.set_param(
            "TimeZone".to_string(),
            "America/Los_Angeles".to_string(),
            false,
        );
        params2.set_param("client_encoding".to_string(), "LATIN1".to_string(), false);

        let diff = params1.compare_params(&params2, true);

        assert_eq!(diff.len(), 2);
        assert_eq!(
            diff.get("TimeZone"),
            Some(&"America/Los_Angeles".to_string())
        );
        assert_eq!(diff.get("client_encoding"), Some(&"LATIN1".to_string()));
    }

    #[test]
    fn test_compare_params_without_application_name_sync() {
        let mut client = ServerParameters::new();
        client.set_param("application_name".to_string(), "app-a".to_string(), false);
        client.set_param(
            "TimeZone".to_string(),
            "America/Los_Angeles".to_string(),
            false,
        );

        let mut server = ServerParameters::new();
        let diff = server.compare_params(&client, false);
        assert_eq!(diff.len(), 1);
        assert_eq!(
            diff.get("TimeZone"),
            Some(&"America/Los_Angeles".to_string())
        );

        // A drifted server name goes back to pgcat's, not to the client's.
        server.set_param("application_name".to_string(), "app-b".to_string(), false);
        let diff = server.compare_params(&client, false);
        assert_eq!(
            diff.get("application_name"),
            Some(&PGCAT_APPLICATION_NAME.to_string())
        );

        let diff = server.compare_params(&client, true);
        assert_eq!(diff.get("application_name"), Some(&"app-a".to_string()));
    }

    #[test]
    fn test_server_parameters_into_bytes() {
        let params = ServerParameters::new();
        let bytes: BytesMut = (&params).into();

        // Each parameter should start with 'S' (0x53)
        // The bytes should be non-empty and contain parameter status messages
        assert!(!bytes.is_empty());

        // Check that the bytes contain at least one 'S' character (ParameterStatus message)
        assert!(bytes.iter().any(|&b| b == b'S'));
    }

    #[test]
    fn test_server_parameters_add_parameter_message() {
        let mut buffer = BytesMut::new();
        ServerParameters::add_parameter_message("test_key", "test_value", &mut buffer);

        // Check the message format
        assert_eq!(buffer[0], b'S'); // Message type

        // Length is at bytes 1-4 (i32 big-endian)
        let len = i32::from_be_bytes([buffer[1], buffer[2], buffer[3], buffer[4]]);

        // Length should be: 4 (i32 size) + key_len + 1 (null) + value_len + 1 (null)
        let expected_len = 4 + "test_key".len() + 1 + "test_value".len() + 1;
        assert_eq!(len as usize, expected_len);

        // Check that key and value are in the buffer
        let key_start = 5;
        let key_end = key_start + "test_key".len();
        assert_eq!(&buffer[key_start..key_end], b"test_key");
        assert_eq!(buffer[key_end], 0); // null terminator

        let value_start = key_end + 1;
        let value_end = value_start + "test_value".len();
        assert_eq!(&buffer[value_start..value_end], b"test_value");
        assert_eq!(buffer[value_end], 0); // null terminator
    }

    #[test]
    fn test_server_parameters_clone() {
        let params = ServerParameters::new();
        let cloned = params.clone();

        assert_eq!(params.parameters.len(), cloned.parameters.len());
        assert_eq!(params.get_application_name(), cloned.get_application_name());
    }

    // ==================== TRACKED_PARAMETERS Tests ====================

    #[test]
    fn test_tracked_parameters_contains_expected() {
        assert!(TRACKED_PARAMETERS.contains("client_encoding"));
        assert!(TRACKED_PARAMETERS.contains("DateStyle"));
        assert!(TRACKED_PARAMETERS.contains("TimeZone"));
        assert!(TRACKED_PARAMETERS.contains("standard_conforming_strings"));
        assert!(TRACKED_PARAMETERS.contains("application_name"));
    }

    #[test]
    fn test_tracked_parameters_count() {
        // Currently 5 tracked parameters
        assert_eq!(TRACKED_PARAMETERS.len(), 5);
    }

    #[test]
    fn test_sync_parameters_query_generation() {
        // Verify that the SET query generation properly handles quoting.
        // This tests the logic extracted from sync_parameters.

        // Normal value without quotes
        let value = "utf-8";
        let trimmed = value.trim_matches('\'');
        let escaped = trimmed.replace('\'', "''");
        let result = format!("SET {} TO '{}';", "client_encoding", escaped);
        assert_eq!(result, "SET client_encoding TO 'utf-8';");

        // Value already wrapped in single quotes (the bug scenario)
        let value = "'utf-8'";
        let trimmed = value.trim_matches('\'');
        let escaped = trimmed.replace('\'', "''");
        let result = format!("SET {} TO '{}';", "client_encoding", escaped);
        assert_eq!(result, "SET client_encoding TO 'utf-8';");

        // Value with internal single quote
        let value = "O'Brien";
        let trimmed = value.trim_matches('\'');
        let escaped = trimmed.replace('\'', "''");
        let result = format!("SET {} TO '{}';", "application_name", escaped);
        assert_eq!(result, "SET application_name TO 'O''Brien';");

        // Value that is just a normal string
        let value = "America/New_York";
        let trimmed = value.trim_matches('\'');
        let escaped = trimmed.replace('\'', "''");
        let result = format!("SET {} TO '{}';", "TimeZone", escaped);
        assert_eq!(result, "SET TimeZone TO 'America/New_York';");
    }
}
