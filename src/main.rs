#![cfg_attr(target_os = "windows", windows_subsystem = "windows")]

use ghast::{connect::TargetAddr, Account, Behavior, BotHandle, Client, ClientError, GameVersion, Interests, SessionEnd, Swarm, TickContext};
use hickory_resolver::{TokioResolver, proto::rr::RData};
use serde::Deserialize;
use sha2::{Digest, Sha256};
use slint::{ComponentHandle, Model, VecModel};
use std::collections::{BTreeMap, VecDeque};
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Write};
use std::net::{IpAddr, SocketAddr, ToSocketAddrs};
use std::path::{Path, PathBuf};
use std::process::{Child, Command};
use std::sync::{Arc, Mutex};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc::{self, Receiver, Sender, TryRecvError};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use sysinfo::{Pid, ProcessesToUpdate, System};

slint::include_modules!();

const MAX_BOTS: usize = 100;
const MAX_USERNAME_LENGTH: usize = 16;

#[derive(Debug, Clone)]
struct BotConfig {
    host: String,
    port: u16,
    prefix: String,
    count: usize,
    join_delay_ms: u64,
    workers: usize,
    auth_password: Option<String>,
}

enum SupervisorCommand {
    BulkChat(String),
    AutoReconnect(bool),
    Start(BotConfig),
    Reject(String),
    Stop,
    BotAction { name: String, action: String },
    BotChat { name: String, message: String },
    BulkAction(String),
    Shutdown,
}

enum BotControl {
    Pause(bool),
    Chat(String),
}

struct ManagedBot {
    name: String,
    handle: BotHandle<Result<SessionEnd, ClientError>>,
    controls: Sender<BotControl>,
    /// La tarea ya terminó (permite reconectar solo los caídos).
    ended: Arc<AtomicBool>,
    /// Sustituido por otra sesión: sus eventos finales se ignoran.
    replaced: Arc<AtomicBool>,
    /// Desconectado a mano: la auto-reconexión no lo toca.
    manual_stop: bool,
    spawned_at: Instant,
    down_since: Option<Instant>,
    retries: u32,
}

enum UiEvent {
    Log(String),
    Started { names: Vec<String>, workers: usize, server: String },
    BotJoined(String),
    BotEnded { name: String, detail: String },
    BotLog { name: String, message: String },
    BotPaused { name: String, paused: bool },
    BotStopping(String),
    BotRestarting(String),
    BotRestarted(String),
    Stopped { aborted: usize, stuck_workers: usize },
    StartRejected(String),
    UpdateMessage(String),
    UpdateStatus { generation: u64, message: String },
    UpdateDownloaded { generation: u64, version: String, path: PathBuf, sha256: String },
}

struct AfkBehavior {
    name: String,
    events: Sender<UiEvent>,
    controls: Receiver<BotControl>,
    paused: bool,
    join_reported: bool,
    dead_ticks: u32,
    auth_password: Option<String>,
    registration_attempted: bool,
    login_attempted: bool,
}

impl AfkBehavior {
    fn new(
        name: String,
        events: Sender<UiEvent>,
        controls: Receiver<BotControl>,
        auth_password: Option<String>,
    ) -> Self {
        Self {
            name,
            events,
            controls,
            paused: false,
            join_reported: false,
            dead_ticks: 0,
            auth_password,
            registration_attempted: false,
            login_attempted: false,
        }
    }
}

impl Behavior for AfkBehavior {
    fn name(&self) -> &str {
        "nemesis-afk"
    }

    fn interests(&self) -> Interests {
        Interests::CHAT
    }

    fn tick(&mut self, ctx: &mut TickContext<'_>) {
        if !self.join_reported {
            let _ = self.events.send(UiEvent::BotJoined(self.name.clone()));
            self.join_reported = true;
        }

        loop {
            match self.controls.try_recv() {
                Ok(BotControl::Pause(paused)) => {
                    self.paused = paused;
                    let _ = self.events.send(UiEvent::BotPaused {
                        name: self.name.clone(),
                        paused,
                    });
                }
                Ok(BotControl::Chat(message)) => {
                    ctx.chat(message.clone());
                    let _ = self.events.send(UiEvent::BotLog {
                        name: self.name.clone(),
                        message: format!("Mensaje enviado: {message}"),
                    });
                }
                Err(TryRecvError::Empty) => break,
                Err(TryRecvError::Disconnected) => break,
            }
        }

        // Copy incoming chat before sending commands so the event borrow does
        // not overlap the mutable TickContext used by ctx.chat().
        let incoming_messages = ctx
            .events()
            .chat
            .iter()
            .map(|message| message.plain().to_string())
            .collect::<Vec<_>>();

        for message in incoming_messages {
            let _ = self.events.send(UiEvent::BotLog {
                name: self.name.clone(),
                message: format!("CHAT: {message}"),
            });

            let Some(password) = self.auth_password.as_deref() else {
                continue;
            };

            let normalized = message.to_lowercase();
            // Exige el comando literal: un jugador que escribiera "login" en el
            // chat gastaba el único intento. "/login" manda sobre "registrado".
            let asks_to_register = normalized.contains("/register");
            let asks_to_login = normalized.contains("/login");

            if asks_to_register && !self.registration_attempted {
                ctx.chat(format!("/register {password} {password}"));
                self.registration_attempted = true;
                let _ = self.events.send(UiEvent::BotLog {
                    name: self.name.clone(),
                    message: "AuthMe: comando de registro enviado automáticamente.".into(),
                });
            } else if asks_to_login && !self.login_attempted {
                ctx.chat(format!("/login {password}"));
                self.login_attempted = true;
                let _ = self.events.send(UiEvent::BotLog {
                    name: self.name.clone(),
                    message: "AuthMe: comando de inicio de sesión enviado automáticamente.".into(),
                });
            }
        }

        if self.paused {
            return;
        }

        if ctx.is_dead() {
            self.dead_ticks = self.dead_ticks.saturating_add(1);
            // Reintenta cada segundo si el primer respawn no surtió efecto.
            if self.dead_ticks % 20 == 0 {
                ctx.respawn();
            }
        } else {
            self.dead_ticks = 0;
        }
    }
}

struct ActiveSwarm {
    swarm: Swarm,
    bots: Vec<ManagedBot>,
    config: BotConfig,
    address: SocketAddr,
    shared_chunks: ghast::world::SharedChunks,
}

#[derive(Debug)]
struct DownloadedUpdate {
    version: String,
    path: PathBuf,
    sha256: String,
}

fn validate_config(
    host: String,
    port: String,
    prefix: String,
    count: String,
    delay: String,
    workers: String,
    auth_password: String,
) -> Result<BotConfig, String> {
    let host = host.trim().to_owned();
    if host.is_empty() || host.chars().any(char::is_whitespace) {
        return Err("Introduce una dirección de servidor válida.".into());
    }

    let port = port
        .trim()
        .parse::<u16>()
        .map_err(|_| "El puerto debe ser un número entre 1 y 65535.".to_string())?;
    if port == 0 {
        return Err("El puerto debe ser mayor que cero.".into());
    }

    let prefix = prefix.trim().to_owned();
    if prefix.is_empty()
        || !prefix
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_')
    {
        return Err("El prefijo solo puede contener letras, números y guion bajo.".into());
    }

    let count = count
        .trim()
        .parse::<usize>()
        .map_err(|_| "La cantidad de bots debe ser un número.".to_string())?;
    if !(1..=MAX_BOTS).contains(&count) {
        return Err(format!("La cantidad debe estar entre 1 y {MAX_BOTS} bots."));
    }

    let join_delay_ms = delay
        .trim()
        .parse::<u64>()
        .map_err(|_| "El intervalo debe ser un número de milisegundos.".to_string())?;
    if !(200..=60_000).contains(&join_delay_ms) {
        return Err("El intervalo debe estar entre 200 y 60000 ms.".into());
    }

    let workers = workers
        .trim()
        .parse::<usize>()
        .map_err(|_| "Los trabajadores deben ser un número.".to_string())?;
    if !(1..=16).contains(&workers) || workers > count {
        return Err(format!("Los trabajadores deben estar entre 1 y {count} (máximo 16)."));
    }

    let auth_password = auth_password.trim().to_owned();
    if auth_password.chars().any(char::is_whitespace) {
        return Err("La contraseña de AuthMe no puede contener espacios.".into());
    }
    let auth_password = (!auth_password.is_empty()).then_some(auth_password);

    for index in 1..=count {
        let username = format!("{prefix}{index}");
        if username.len() > MAX_USERNAME_LENGTH {
            return Err(format!(
                "El nombre '{username}' supera los 16 caracteres permitidos por Minecraft."
            ));
        }
    }

    Ok(BotConfig {
        host,
        port,
        prefix,
        count,
        join_delay_ms,
        workers,
        auth_password,
    })
}

fn resolve_minecraft_srv(host: &str) -> Result<Option<(String, u16)>, String> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|error| format!("No se pudo iniciar el resolvedor DNS: {error}"))?;
    let resolver = TokioResolver::builder_tokio()
        .map_err(|error| format!("No se pudo leer la configuración DNS del sistema: {error}"))?
        .build()
        .map_err(|error| format!("No se pudo crear el resolvedor DNS: {error}"))?;
    let query = format!("_minecraft._tcp.{}.", host.trim_end_matches('.'));
    let lookup = match runtime.block_on(resolver.srv_lookup(query)) {
        Ok(lookup) => lookup,
        Err(_) => return Ok(None),
    };

    let records: Vec<(u16, u16, u16, String)> = lookup
        .answers()
        .iter()
        .filter_map(|record| match &record.data {
            RData::SRV(srv) => Some((srv.priority, srv.weight, srv.port, srv.target.to_utf8())),
            _ => None,
        })
        .collect();

    if records.is_empty() {
        return Ok(None);
    }
    if records.iter().any(|record| record.3 == ".") {
        return Err("El DNS indica que este dominio no ofrece un servicio Minecraft.".into());
    }

    let Some(best_priority) = records.iter().map(|record| record.0).min() else {
        return Ok(None);
    };
    let candidates: Vec<_> = records
        .into_iter()
        .filter(|record| record.0 == best_priority)
        .collect();
    let total_weight: u64 = candidates.iter().map(|record| u64::from(record.1)).sum();

    let selected = if total_weight == 0 {
        candidates.first()
    } else {
        let tick = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos() as u64;
        let slot = tick % total_weight;
        let mut accumulated = 0_u64;
        candidates.iter().find(|record| {
            accumulated += u64::from(record.1);
            slot < accumulated
        })
    };
    let Some(selected) = selected else {
        return Ok(None);
    };

    Ok(Some((selected.3.trim_end_matches('.').to_owned(), selected.2)))
}

fn resolve_server_address(host: &str, port: u16) -> Result<SocketAddr, String> {
    let host = host.trim().trim_end_matches('.');
    if let Ok(ip) = host.parse::<IpAddr>() {
        return Ok(SocketAddr::new(ip, port));
    }

    // Minecraft SRV lookup applies to the default port. A custom port entered
    // by the user must always take precedence over DNS SRV records.
    if port == 25565
        && host.contains('.')
        && let Some((srv_host, srv_port)) = resolve_minecraft_srv(host)?
    {
        return (srv_host.as_str(), srv_port)
            .to_socket_addrs()
            .map_err(|error| format!("No se pudo resolver el destino SRV '{srv_host}': {error}"))?
            .next()
            .ok_or_else(|| format!("El destino SRV '{srv_host}' no tiene direcciones IP."));
    }

    (host, port)
        .to_socket_addrs()
        .map_err(|error| format!("No se pudo resolver el servidor '{host}:{port}': {error}"))?
        .next()
        .ok_or_else(|| format!("No se encontraron direcciones IP para '{host}:{port}'."))
}

fn spawn_managed_bot(
    swarm: &Swarm,
    name: String,
    address: SocketAddr,
    shared_chunks: &ghast::world::SharedChunks,
    events: &Sender<UiEvent>,
    auth_password: Option<String>,
) -> Result<ManagedBot, String> {
    let account = Account::offline(&name)
        .map_err(|error| format!("No se pudo preparar la identidad offline de {name}: {error}"))?;
    let client = Client::new(TargetAddr::Ip(address), GameVersion::V26_3, account)
        .shared_chunks(shared_chunks);
    let (control_tx, control_rx) = mpsc::channel();
    let bot_name = name.clone();
    let bot_events = events.clone();
    let ended = Arc::new(AtomicBool::new(false));
    let replaced = Arc::new(AtomicBool::new(false));
    let task_ended = ended.clone();
    let task_replaced = replaced.clone();
    let handle = swarm.spawn(move |bot| async move {
        let mut behavior = AfkBehavior::new(
            bot_name.clone(),
            bot_events.clone(),
            control_rx,
            auth_password,
        );
        let result = client.run_until(&mut behavior, bot.stopped()).await;
        let detail = match &result {
            Ok(end) => format!("Sesión finalizada: {end:?}"),
            Err(error) => format!("Error de conexión: {error}"),
        };
        task_ended.store(true, Ordering::SeqCst);
        if !task_replaced.load(Ordering::SeqCst) {
            let _ = bot_events.send(UiEvent::BotEnded {
                name: bot_name,
                detail,
            });
        }
        result
    });
    Ok(ManagedBot {
        name,
        handle,
        controls: control_tx,
        ended,
        replaced,
        manual_stop: false,
        spawned_at: Instant::now(),
        down_since: None,
        retries: 0,
    })
}

fn build_swarm(config: BotConfig, events: &Sender<UiEvent>) -> Result<ActiveSwarm, String> {
    let address = resolve_server_address(&config.host, config.port)?;
    let shared_chunks = ghast::world::SharedChunks::new();
    let swarm = Swarm::builder()
        .workers(config.workers)
        .join_delay(Duration::from_millis(config.join_delay_ms))
        .thread_name("nemesis-swarm")
        .build()
        .map_err(|error| format!("No se pudieron iniciar los trabajadores de Ghast: {error}"))?;

    let names = (1..=config.count)
        .map(|index| format!("{}{index}", config.prefix))
        .collect::<Vec<_>>();
    let _ = events.send(UiEvent::Started {
        names: names.clone(),
        workers: config.workers,
        server: format!("{}:{} · Minecraft 26.3 · Offline", config.host, config.port),
    });

    let mut bots = Vec::with_capacity(config.count);
    for name in names {
        match spawn_managed_bot(
            &swarm,
            name,
            address,
            &shared_chunks,
            events,
            config.auth_password.clone(),
        ) {
            Ok(bot) => bots.push(bot),
            Err(error) => {
                let _ = swarm.shutdown(Duration::from_secs(2));
                return Err(error);
            }
        }
    }

    Ok(ActiveSwarm {
        swarm,
        bots,
        config,
        address,
        shared_chunks,
    })
}

/// Reconecta como mucho un bot caído por pasada, con espera creciente
/// (10 s, 20 s... hasta 60 s) para no saturar el servidor.
fn reconnect_fallen(group: &mut ActiveSwarm, events: &Sender<UiEvent>) {
    for bot in &mut group.bots {
        if bot.manual_stop || !bot.ended.load(Ordering::SeqCst) {
            continue;
        }
        let down_since = *bot.down_since.get_or_insert_with(Instant::now);
        // Una sesión larga reinicia la penalización.
        if down_since.duration_since(bot.spawned_at) > Duration::from_secs(60) {
            bot.retries = 0;
        }
        let wait = Duration::from_secs(u64::from(bot.retries.min(5) + 1) * 10);
        if down_since.elapsed() < wait {
            continue;
        }
        let name = bot.name.clone();
        let retries = bot.retries.saturating_add(1);
        let _ = events.send(UiEvent::BotRestarting(name.clone()));
        match spawn_managed_bot(
            &group.swarm,
            name.clone(),
            group.address,
            &group.shared_chunks,
            events,
            group.config.auth_password.clone(),
        ) {
            Ok(mut new_bot) => {
                new_bot.retries = retries;
                *bot = new_bot;
                let _ = events.send(UiEvent::BotRestarted(name));
            }
            Err(detail) => {
                bot.retries = retries;
                bot.down_since = Some(Instant::now());
                let _ = events.send(UiEvent::BotEnded { name, detail });
            }
        }
        break;
    }
}

/// Ajustes recordados entre sesiones. La contraseña de AuthMe no se guarda.
fn settings_path() -> Option<PathBuf> {
    let base = std::env::var_os("APPDATA")?;
    Some(PathBuf::from(base).join("Nemesis").join("ajustes.txt"))
}

fn save_settings(config: &BotConfig) {
    let Some(path) = settings_path() else { return };
    if let Some(dir) = path.parent() {
        let _ = fs::create_dir_all(dir);
    }
    let _ = fs::write(
        path,
        format!(
            "host={}\nport={}\nprefix={}\ncount={}\ndelay={}\nworkers={}\n",
            config.host,
            config.port,
            config.prefix,
            config.count,
            config.join_delay_ms,
            config.workers
        ),
    );
}

fn load_settings(ui: &MainWindow) {
    let Some(text) = settings_path().and_then(|path| fs::read_to_string(path).ok()) else {
        return;
    };
    for (key, value) in text.lines().filter_map(|line| line.split_once('=')) {
        let value = value.to_owned().into();
        match key {
            "host" => ui.set_server_host(value),
            "port" => ui.set_server_port(value),
            "prefix" => ui.set_name_prefix(value),
            "count" => ui.set_bot_count(value),
            "delay" => ui.set_join_delay(value),
            "workers" => ui.set_worker_count(value),
            _ => {}
        }
    }
}

fn stop_active(active: ActiveSwarm, events: &Sender<UiEvent>) {
    let report = active.swarm.shutdown(Duration::from_secs(5));
    let _ = events.send(UiEvent::Stopped {
        aborted: report.aborted,
        stuck_workers: report.stuck_workers,
    });
}

fn supervisor_loop(commands: Receiver<SupervisorCommand>, events: Sender<UiEvent>) {
    let mut active: Option<ActiveSwarm> = None;
    let mut last_config: Option<BotConfig> = None;

    let mut auto_reconnect = false;

    loop {
        if auto_reconnect && let Some(group) = active.as_mut() {
            reconnect_fallen(group, &events);
        }
        let command = match commands.recv_timeout(Duration::from_secs(1)) {
            Ok(command) => command,
            Err(mpsc::RecvTimeoutError::Timeout) => continue,
            Err(mpsc::RecvTimeoutError::Disconnected) => break,
        };
        match command {
            SupervisorCommand::AutoReconnect(enabled) => {
                auto_reconnect = enabled;
                let state = if enabled { "activada" } else { "desactivada" };
                let _ = events.send(UiEvent::Log(format!("Auto-reconexión {state}.")));
            }
            SupervisorCommand::BulkChat(message) => {
                let message = message.trim();
                let Some(group) = active.as_ref() else {
                    let _ = events.send(UiEvent::Log("No hay bots activos.".into()));
                    continue;
                };
                if message.is_empty() {
                    continue;
                }
                for bot in group.bots.iter().filter(|b| !b.ended.load(Ordering::SeqCst)) {
                    let _ = bot.controls.send(BotControl::Chat(message.to_owned()));
                }
            }
            SupervisorCommand::Start(config) => {
                if let Some(previous) = active.take() {
                    let _ = events.send(UiEvent::Log(
                        "Deteniendo el grupo anterior antes de iniciar otro...".into(),
                    ));
                    stop_active(previous, &events);
                }

                let _ = events.send(UiEvent::Log(format!(
                    "Preparando {} bots para {}:{} (Minecraft 26.3 / offline)...",
                    config.count, config.host, config.port
                )));

                match build_swarm(config.clone(), &events) {
                    Ok(swarm) => {
                        last_config = Some(config);
                        let _ = events.send(UiEvent::Log(
                            "Grupo creado. Esperando las conexiones al servidor...".into(),
                        ));
                        active = Some(swarm);
                    }
                    Err(error) => {
                        let _ = events.send(UiEvent::StartRejected(error.clone()));
                        let _ = events.send(UiEvent::Log(format!("ERROR: {error}")));
                    }
                }
            }
            SupervisorCommand::Reject(error) => {
                let _ = events.send(UiEvent::StartRejected(error.clone()));
                let _ = events.send(UiEvent::Log(format!("ERROR: {error}")));
            }
            SupervisorCommand::BotAction { name, action } => {
                let Some(group) = active.as_mut() else {
                    let _ = events.send(UiEvent::Log("No hay bots activos que administrar.".into()));
                    continue;
                };
                let Some(index) = group.bots.iter().position(|bot| bot.name == name) else {
                    let _ = events.send(UiEvent::Log(format!("No se encontró el bot {name}.")));
                    continue;
                };

                match action.as_str() {
                    "disconnect" => {
                        // Si ya cayó no habrá BotEnded: evita dejarlo "deteniendo".
                        if group.bots[index].ended.load(Ordering::SeqCst) {
                            group.bots[index].manual_stop = true;
                            continue;
                        }
                        group.bots[index].manual_stop = true;
                        group.bots[index].handle.stop();
                        let _ = events.send(UiEvent::BotStopping(name.clone()));
                        let _ = events.send(UiEvent::Log(format!("Desconexión solicitada para {name}.")));
                    }
                    "pause" | "resume" => {
                        let paused = action == "pause";
                        let _ = group.bots[index].controls.send(BotControl::Pause(paused));
                    }
                    "restart" | "reconnect" => {
                        group.bots[index].replaced.store(true, Ordering::SeqCst);
                        group.bots[index].handle.stop();
                        let _ = events.send(UiEvent::BotRestarting(name.clone()));
                        let replacement = spawn_managed_bot(
                            &group.swarm,
                            name.clone(),
                            group.address,
                            &group.shared_chunks,
                            &events,
                            group.config.auth_password.clone(),
                        );
                        match replacement {
                            Ok(bot) => {
                                group.bots[index] = bot;
                                let _ = events.send(UiEvent::BotRestarted(name.clone()));
                                let _ = events.send(UiEvent::Log(format!("Reinicio solicitado para {name}.")));
                            }
                            Err(error) => {
                                let _ = events.send(UiEvent::BotEnded { name: name.clone(), detail: error.clone() });
                                let _ = events.send(UiEvent::Log(error));
                            }
                        }
                    }
                    _ => {}
                }
            }
            SupervisorCommand::BotChat { name, message } => {
                if message.trim().is_empty() {
                    continue;
                }
                if let Some(group) = active.as_ref()
                    && let Some(bot) = group.bots.iter().find(|bot| bot.name == name)
                {
                    if bot.controls.send(BotControl::Chat(message.clone())).is_err() {
                        let _ = events.send(UiEvent::BotLog {
                            name: name.clone(),
                            message: "No se pudo enviar el mensaje: el bot ya no está disponible.".into(),
                        });
                    }
                }
            }
            SupervisorCommand::BulkAction(action) => {
                match action.as_str() {
                    "connect" => {
                        if let Some(group) = active.as_mut() {
                            // Reconecta únicamente los bots que se hayan caído.
                            for bot in group.bots.iter_mut().filter(|b| b.ended.load(Ordering::SeqCst)) {
                                let name = bot.name.clone();
                                let _ = events.send(UiEvent::BotRestarting(name.clone()));
                                match spawn_managed_bot(&group.swarm, name.clone(), group.address, &group.shared_chunks, &events, group.config.auth_password.clone()) {
                                    Ok(new_bot) => {
                                        *bot = new_bot;
                                        let _ = events.send(UiEvent::BotRestarted(name));
                                    }
                                    Err(detail) => {
                                        let _ = events.send(UiEvent::BotEnded { name, detail });
                                    }
                                }
                            }
                        } else {
                            if let Some(config) = last_config.clone() {
                                match build_swarm(config, &events) {
                                    Ok(group) => active = Some(group),
                                    Err(error) => {
                                        let _ = events.send(UiEvent::StartRejected(error.clone()));
                                        let _ = events.send(UiEvent::Log(error));
                                    }
                                }
                            } else {
                                let _ = events.send(UiEvent::Log("Configura e inicia un grupo desde el panel de control primero.".into()));
                            }
                        }
                    }
                    "disconnect" => {
                        if let Some(group) = active.take() {
                            stop_active(group, &events);
                        }
                    }
                    "pause" | "resume" => {
                        if let Some(group) = active.as_ref() {
                            let paused = action == "pause";
                            for bot in &group.bots {
                                let _ = bot.controls.send(BotControl::Pause(paused));
                            }
                        }
                    }
                    "restart" => {
                        if let Some(group) = active.take() {
                            let config = group.config.clone();
                            stop_active(group, &events);
                            match build_swarm(config.clone(), &events) {
                                Ok(restarted) => {
                                    last_config = Some(config);
                                    active = Some(restarted);
                                }
                                Err(error) => {
                                    let _ = events.send(UiEvent::StartRejected(error.clone()));
                                    let _ = events.send(UiEvent::Log(error));
                                }
                            }
                        } else if let Some(config) = last_config.clone() {
                            match build_swarm(config.clone(), &events) {
                                Ok(restarted) => {
                                    active = Some(restarted);
                                    last_config = Some(config);
                                }
                                Err(error) => {
                                    let _ = events.send(UiEvent::StartRejected(error.clone()));
                                    let _ = events.send(UiEvent::Log(error));
                                }
                            }
                        }
                    }
                    _ => {}
                }
            }
            SupervisorCommand::Stop => {
                if let Some(previous) = active.take() {
                    let _ = events.send(UiEvent::Log("Solicitando desconexión de los bots...".into()));
                    stop_active(previous, &events);
                } else {
                    let _ = events.send(UiEvent::Stopped {
                        aborted: 0,
                        stuck_workers: 0,
                    });
                }
            }
            SupervisorCommand::Shutdown => {
                if let Some(previous) = active.take() {
                    stop_active(previous, &events);
                }
                break;
            }
        }
    }
}

const GITHUB_REPO: &str = "Santyxs/Nemesis";

const MAX_UPDATE_BYTES: u64 = 256 * 1024 * 1024;
const INSTALLER_WAIT: Duration = Duration::from_secs(90);
const STARTUP_ACK_WAIT: Duration = Duration::from_secs(30);

#[derive(Deserialize)]
struct GitHubRelease {
    tag_name: String,
    assets: Vec<GitHubReleaseAsset>,
}

#[derive(Deserialize)]
struct GitHubReleaseAsset {
    name: String,
    browser_download_url: String,
    digest: Option<String>,
}

fn parse_version(value: &str) -> Option<(u64, u64, u64)> {
    let value = value.strip_prefix('v').unwrap_or(value);
    let mut parts = value.split('.');
    let major = parts.next()?.parse().ok()?;
    let minor = parts.next()?.parse().ok()?;
    let patch = parts.next()?.parse().ok()?;
    if parts.next().is_some() {
        return None;
    }
    Some((major, minor, patch))
}

fn to_hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn sha256_file(path: &Path) -> Result<String, String> {
    let mut file = File::open(path)
        .map_err(|error| format!("No se pudo abrir {}: {error}", path.display()))?;
    let mut hasher = Sha256::new();
    let mut buffer = [0_u8; 64 * 1024];

    loop {
        let read = file
            .read(&mut buffer)
            .map_err(|error| format!("No se pudo leer {}: {error}", path.display()))?;
        if read == 0 {
            break;
        }
        hasher.update(&buffer[..read]);
    }

    Ok(to_hex(&hasher.finalize()))
}

fn download_release_asset(
    client: &reqwest::blocking::Client,
    url: &str,
    expected_sha256: &str,
    generation: u64,
) -> Result<PathBuf, String> {
    let mut response = client
        .get(url)
        .send()
        .map_err(|error| format!("No se pudo descargar Nemesis.exe: {error}"))?
        .error_for_status()
        .map_err(|error| format!("GitHub rechazó la descarga: {error}"))?;

    if response
        .content_length()
        .is_some_and(|length| length == 0 || length > MAX_UPDATE_BYTES)
    {
        return Err("El tamaño del ejecutable descargado no es válido.".into());
    }

    let nonce = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    let path = std::env::temp_dir().join(format!(
        "Nemesis-update-{}-{generation}-{nonce}.exe",
        std::process::id()
    ));

    let mut output = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&path)
        .map_err(|error| format!("No se pudo preparar el archivo temporal: {error}"))?;

    let download_result = (|| -> Result<String, String> {
        let mut hasher = Sha256::new();
        let mut buffer = [0_u8; 64 * 1024];
        let mut downloaded = 0_u64;

        loop {
            let read = response
                .read(&mut buffer)
                .map_err(|error| format!("La descarga se interrumpió: {error}"))?;
            if read == 0 {
                break;
            }

            downloaded = downloaded.saturating_add(read as u64);
            if downloaded > MAX_UPDATE_BYTES {
                return Err("El ejecutable supera el tamaño máximo permitido.".into());
            }

            output
                .write_all(&buffer[..read])
                .map_err(|error| format!("No se pudo guardar la descarga: {error}"))?;
            hasher.update(&buffer[..read]);
        }

        if downloaded == 0 {
            return Err("GitHub devolvió un ejecutable vacío.".into());
        }

        output
            .flush()
            .and_then(|_| output.sync_all())
            .map_err(|error| format!("No se pudo finalizar el archivo descargado: {error}"))?;

        Ok(to_hex(&hasher.finalize()))
    })();

    let actual_sha256 = match download_result {
        Ok(hash) => hash,
        Err(error) => {
            drop(output);
            let _ = fs::remove_file(&path);
            return Err(error);
        }
    };
    drop(output);

    if actual_sha256 != expected_sha256.to_ascii_lowercase() {
        let _ = fs::remove_file(&path);
        return Err(
            "La verificación SHA-256 ha fallado. El ejecutable descargado no coincide con la Release."
                .into(),
        );
    }

    Ok(path)
}

fn check_for_updates(generation: u64, events: Sender<UiEvent>) {
    let result = (|| -> Result<Option<DownloadedUpdate>, String> {
        let client = reqwest::blocking::Client::builder()
            .user_agent("Nemesis-Updater")
            .timeout(Duration::from_secs(300))
            .build()
            .map_err(|error| format!("No se pudo preparar la conexión con GitHub: {error}"))?;

        let release: GitHubRelease = client
            .get(format!("https://api.github.com/repos/{GITHUB_REPO}/releases/latest"))
            .header("Accept", "application/vnd.github+json")
            .send()
            .map_err(|error| format!("No se pudo consultar GitHub: {error}"))?
            .error_for_status()
            .map_err(|error| format!("GitHub no pudo devolver la última Release: {error}"))?
            .json()
            .map_err(|error| format!("La respuesta de GitHub no es válida: {error}"))?;

        let latest = parse_version(&release.tag_name).ok_or_else(|| {
            format!(
                "La versión publicada '{}' no tiene un formato válido.",
                release.tag_name
            )
        })?;
        let current = parse_version(env!("CARGO_PKG_VERSION"))
            .ok_or_else(|| "La versión instalada no tiene un formato válido.".to_string())?;

        if latest <= current {
            return Ok(None);
        }

        let asset = release
            .assets
            .iter()
            .find(|asset| asset.name == "Nemesis.exe")
            .ok_or_else(|| "La última Release no contiene el archivo Nemesis.exe.".to_string())?;

        let parsed_url = reqwest::Url::parse(&asset.browser_download_url)
            .map_err(|error| format!("GitHub devolvió una URL de descarga no válida: {error}"))?;
        if parsed_url.scheme() != "https"
            || parsed_url.host_str() != Some("github.com")
            || !parsed_url
                .path()
                .starts_with(&format!("/{GITHUB_REPO}/releases/download/"))
        {
            return Err("La URL del ejecutable no pertenece al repositorio oficial.".into());
        }

        let expected_sha256 = asset
            .digest
            .as_deref()
            .and_then(|digest| digest.strip_prefix("sha256:"))
            .filter(|digest| {
                digest.len() == 64 && digest.bytes().all(|byte| byte.is_ascii_hexdigit())
            })
            .ok_or_else(|| {
                "La Release no proporciona un SHA-256 válido para verificar el ejecutable."
                    .to_string()
            })?;

        let path = download_release_asset(
            &client,
            &asset.browser_download_url,
            expected_sha256,
            generation,
        )?;

        Ok(Some(DownloadedUpdate {
            version: release.tag_name.trim_start_matches('v').to_owned(),
            path,
            sha256: expected_sha256.to_ascii_lowercase(),
        }))
    })();

    match result {
        Ok(Some(update)) => {
            let cleanup_path = update.path.clone();
            if events
                .send(UiEvent::UpdateDownloaded {
                    generation,
                    version: update.version,
                    path: update.path,
                    sha256: update.sha256,
                })
                .is_err()
            {
                let _ = fs::remove_file(cleanup_path);
            }
        }
        Ok(None) => {
            let _ = events.send(UiEvent::UpdateStatus {
                generation,
                message: format!("Ya tienes la última versión ({}).", env!("CARGO_PKG_VERSION")),
            });
        }
        Err(error) => {
            let _ = events.send(UiEvent::UpdateStatus {
                generation,
                message: format!("No se pudo buscar/descargar la actualización: {error}"),
            });
        }
    }
}

fn rollback_update(destination: &Path, backup: &Path) -> Result<(), String> {
    match fs::remove_file(destination) {
        Ok(()) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => {
            return Err(format!(
                "No se pudo retirar el ejecutable nuevo para restaurar la copia: {error}"
            ));
        }
    }

    if fs::rename(backup, destination).is_ok() {
        return Ok(());
    }

    // If Windows refuses the rename (for example, because security software
    // temporarily holds the backup), restore through a verified sibling copy.
    let restore = backup.with_extension("restore.tmp");
    fs::copy(backup, &restore)
        .map_err(|error| format!("No se pudo copiar la versión anterior para restaurarla: {error}"))?;

    let backup_hash = sha256_file(backup)?;
    let restore_hash = sha256_file(&restore)?;
    if backup_hash != restore_hash {
        let _ = fs::remove_file(&restore);
        return Err("La copia de recuperación no coincide con el ejecutable anterior.".into());
    }

    if let Err(error) = fs::rename(&restore, destination) {
        let _ = fs::remove_file(&restore);
        return Err(format!("No se pudo colocar la copia de recuperación: {error}"));
    }

    let _ = fs::remove_file(backup);
    Ok(())
}

fn wait_for_updated_app(child: &mut Child, acknowledgement: &Path) -> Result<(), String> {
    let started = Instant::now();

    loop {
        if acknowledgement.is_file() {
            let _ = fs::remove_file(acknowledgement);
            return Ok(());
        }

        match child.try_wait() {
            Ok(Some(status)) => {
                return Err(format!(
                    "La nueva versión se cerró antes de inicializar la interfaz (código: {status})."
                ));
            }
            Ok(None) => {}
            Err(error) => {
                let _ = child.kill();
                let _ = child.wait();
                return Err(format!("No se pudo comprobar el arranque de Nemesis: {error}"));
            }
        }

        if started.elapsed() >= STARTUP_ACK_WAIT {
            let _ = child.kill();
            let _ = child.wait();
            let _ = fs::remove_file(acknowledgement);
            return Err(
                "La nueva versión no confirmó el inicio de su interfaz. Se restaurará la versión anterior."
                    .into(),
            );
        }

        thread::sleep(Duration::from_millis(200));
    }
}

fn apply_update_helper(
    source: &Path,
    destination: &Path,
    expected_sha256: &str,
    helper_path: &Path,
) -> Result<(), String> {
    let expected_sha256 = expected_sha256.to_ascii_lowercase();
    let source_hash = sha256_file(source)?;
    if source_hash != expected_sha256 {
        return Err("El archivo temporal no supera la verificación SHA-256.".into());
    }

    let parent = destination
        .parent()
        .ok_or_else(|| "No se pudo localizar la carpeta de instalación de Nemesis.".to_string())?;
    let nonce = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    let staged = parent.join(format!(".nemesis-update-{}-{nonce}.exe", std::process::id()));
    let backup = parent.join(format!(".nemesis-backup-{}-{nonce}.exe", std::process::id()));
    let acknowledgement = std::env::temp_dir().join(format!(
        "Nemesis-startup-ack-{}-{nonce}.tmp",
        std::process::id()
    ));

    if let Err(error) = fs::copy(source, &staged) {
        let _ = fs::remove_file(&staged);
        return Err(format!(
            "No se pudo preparar el nuevo ejecutable junto a Nemesis: {error}"
        ));
    }

    let staged_hash = match sha256_file(&staged) {
        Ok(hash) => hash,
        Err(error) => {
            let _ = fs::remove_file(&staged);
            return Err(error);
        }
    };
    if staged_hash != expected_sha256 {
        let _ = fs::remove_file(&staged);
        return Err("La copia preparada para instalar no supera la verificación SHA-256.".into());
    }

    let started = Instant::now();
    loop {
        match fs::rename(destination, &backup) {
            Ok(()) => break,
            Err(error) if started.elapsed() < INSTALLER_WAIT => {
                let _ = error;
                thread::sleep(Duration::from_millis(250));
            }
            Err(error) => {
                let _ = fs::remove_file(&staged);
                return Err(format!(
                    "Windows no liberó Nemesis.exe para sustituirlo. No se ha modificado la instalación: {error}"
                ));
            }
        }
    }

    if let Err(error) = fs::rename(&staged, destination) {
        let rollback = rollback_update(destination, &backup);
        let _ = fs::remove_file(&staged);
        return Err(match rollback {
            Ok(()) => format!("No se pudo instalar la nueva versión: {error}. Se restauró la versión anterior."),
            Err(rollback_error) => format!(
                "No se pudo instalar la nueva versión: {error}. {rollback_error}"
            ),
        });
    }

    let installed_hash = match sha256_file(destination) {
        Ok(hash) => hash,
        Err(error) => {
            let rollback = rollback_update(destination, &backup);
            return Err(format!(
                "No se pudo verificar el ejecutable instalado: {error}. {}",
                rollback.err().unwrap_or_else(|| "Se restauró la versión anterior.".into())
            ));
        }
    };
    if installed_hash != expected_sha256 {
        let rollback = rollback_update(destination, &backup);
        return Err(format!(
            "La verificación del ejecutable instalado ha fallado. {}",
            rollback.err().unwrap_or_else(|| "Se restauró la versión anterior.".into())
        ));
    }

    let mut restart = Command::new(destination);
    restart
        .arg("--cleanup-installer")
        .arg(helper_path)
        .arg("--update-startup-ack")
        .arg(&acknowledgement);
    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt;
        restart.creation_flags(0x08000000);
    }

    let mut child = match restart.spawn() {
        Ok(child) => child,
        Err(error) => {
            let rollback = rollback_update(destination, &backup);
            return Err(format!(
                "No se pudo iniciar la nueva versión de Nemesis: {error}. {}",
                rollback.err().unwrap_or_else(|| "Se restauró la versión anterior.".into())
            ));
        }
    };

    if let Err(error) = wait_for_updated_app(&mut child, &acknowledgement) {
        let rollback = rollback_update(destination, &backup);
        return Err(format!(
            "{error} {}",
            rollback.err().unwrap_or_else(|| "Se restauró la versión anterior.".into())
        ));
    }

    let _ = fs::remove_file(source);
    let _ = fs::remove_file(backup);
    Ok(())
}

#[cfg(windows)]
#[link(name = "user32")]
unsafe extern "system" {
    fn MessageBoxW(
        window: *mut std::ffi::c_void,
        text: *const u16,
        caption: *const u16,
        kind: u32,
    ) -> i32;
}

fn show_update_error(message: &str) {
    #[cfg(windows)]
    {
        let text: Vec<u16> = message.encode_utf16().chain(std::iter::once(0)).collect();
        let caption: Vec<u16> = "Nemesis · Error al actualizar"
            .encode_utf16()
            .chain(std::iter::once(0))
            .collect();
        unsafe {
            MessageBoxW(std::ptr::null_mut(), text.as_ptr(), caption.as_ptr(), 0x10);
        }
    }
    #[cfg(not(windows))]
    eprintln!("Nemesis update error: {message}");
}

fn launch_recovery(destination: &Path, helper_path: &Path) {
    let mut restart = Command::new(destination);
    restart.arg("--cleanup-installer").arg(helper_path);
    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt;
        restart.creation_flags(0x08000000);
    }
    let _ = restart.spawn();
}

fn schedule_helper_cleanup(helper_path: PathBuf) {
    let _ = thread::Builder::new()
        .name("nemesis-installer-cleanup".into())
        .spawn(move || {
            for _ in 0..120 {
                match fs::remove_file(&helper_path) {
                    Ok(()) => break,
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => break,
                    Err(_) => thread::sleep(Duration::from_millis(250)),
                }
            }
        });
}

fn install_update(
    update: DownloadedUpdate,
    events: Sender<UiEvent>,
    commands: Sender<SupervisorCommand>,
) {
    let current_exe = match std::env::current_exe() {
        Ok(path) => path,
        Err(error) => {
            let _ = fs::remove_file(&update.path);
            let _ = events.send(UiEvent::UpdateMessage(format!(
                "No se pudo localizar Nemesis.exe: {error}"
            )));
            return;
        }
    };

    let nonce = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    let helper_path = std::env::temp_dir().join(format!(
        "Nemesis-installer-{}-{nonce}.exe",
        std::process::id()
    ));

    if let Err(error) = fs::copy(&current_exe, &helper_path) {
        let _ = fs::remove_file(&update.path);
        let _ = events.send(UiEvent::UpdateMessage(format!(
            "No se pudo preparar el instalador auxiliar: {error}"
        )));
        return;
    }

    let mut installer = Command::new(&helper_path);
    installer
        .arg("--apply-update")
        .arg(&update.path)
        .arg(&current_exe)
        .arg(&update.sha256);
    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt;
        installer.creation_flags(0x08000000);
    }

    match installer.spawn() {
        Ok(child) => {
            drop(child);
            let _ = events.send(UiEvent::UpdateMessage(format!(
                "Instalando la versión {} y reiniciando Nemesis...",
                update.version
            )));
            let _ = commands.send(SupervisorCommand::Shutdown);
            let _ = slint::quit_event_loop();
        }
        Err(error) => {
            let _ = fs::remove_file(&helper_path);
            let _ = fs::remove_file(&update.path);
            let _ = events.send(UiEvent::UpdateMessage(format!(
                "No se pudo iniciar el instalador auxiliar: {error}"
            )));
        }
    }
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<std::ffi::OsString> = std::env::args_os().collect();
    if args
        .get(1)
        .is_some_and(|argument| argument.to_string_lossy() == "--apply-update")
    {
        if args.len() != 5 {
            return Err("Parámetros del instalador auxiliar no válidos.".into());
        }

        let source = PathBuf::from(&args[2]);
        let destination = PathBuf::from(&args[3]);
        let expected_sha256 = args[4].to_string_lossy().to_string();
        let helper_path = std::env::current_exe()?;

        if let Err(error) =
            apply_update_helper(&source, &destination, &expected_sha256, &helper_path)
        {
            let _ = fs::remove_file(&source);
            show_update_error(&error);
            launch_recovery(&destination, &helper_path);
        }
        return Ok(());
    }

    let cleanup_helper = args
        .windows(2)
        .find(|pair| pair[0].to_string_lossy() == "--cleanup-installer")
        .map(|pair| PathBuf::from(&pair[1]));
    let startup_ack = args
        .windows(2)
        .find(|pair| pair[0].to_string_lossy() == "--update-startup-ack")
        .map(|pair| PathBuf::from(&pair[1]));

    if let Some(helper_path) = cleanup_helper {
        schedule_helper_cleanup(helper_path);
    }

    let ui = MainWindow::new()?;
    ui.set_version_text(format!("Versión {}", env!("CARGO_PKG_VERSION")).into());
    let (command_tx, command_rx) = mpsc::channel::<SupervisorCommand>();
    let (event_tx, event_rx) = mpsc::channel::<UiEvent>();
    let update_package = Arc::new(Mutex::new(None::<DownloadedUpdate>));
    let update_generation = Arc::new(AtomicU64::new(0));

    let check_events = event_tx.clone();
    let check_generation = update_generation.clone();
    let check_package = update_package.clone();
    ui.on_check_updates_requested(move || {
        let generation = check_generation.fetch_add(1, Ordering::Relaxed) + 1;
        if let Ok(mut slot) = check_package.lock()
            && let Some(update) = slot.take()
        {
            let _ = fs::remove_file(update.path);
        }
        let events = check_events.clone();
        let _ = events.send(UiEvent::UpdateStatus {
            generation,
            message: "Buscando actualizaciones en GitHub...".into(),
        });
        let _ = thread::Builder::new()
            .name("nemesis-updater-check".into())
            .spawn(move || check_for_updates(generation, events));
    });

    let install_events = event_tx.clone();
    let install_commands = command_tx.clone();
    let install_package = update_package.clone();
    ui.on_install_update_requested(move || {
        let update = install_package.lock().ok().and_then(|mut slot| slot.take());
        if let Some(update) = update {
            install_update(update, install_events.clone(), install_commands.clone());
        }
    });

    // Comprueba las actualizaciones al iniciar, sin bloquear la interfaz.
    let startup_update_events = event_tx.clone();
    let startup_generation = update_generation.fetch_add(1, Ordering::Relaxed) + 1;
    let _ = startup_update_events.send(UiEvent::UpdateStatus {
        generation: startup_generation,
        message: "Buscando actualizaciones en GitHub...".into(),
    });
    let _ = thread::Builder::new()
        .name("nemesis-updater-startup".into())
        .spawn(move || check_for_updates(startup_generation, startup_update_events));

    let supervisor_events = event_tx.clone();
    let supervisor = thread::Builder::new()
        .name("nemesis-supervisor".into())
        .spawn(move || supervisor_loop(command_rx, supervisor_events))?;

    load_settings(&ui);
    let broadcast_sender = command_tx.clone();
    ui.on_bulk_chat(move |message| {
        let _ = broadcast_sender.send(SupervisorCommand::BulkChat(message.to_string()));
    });
    let reconnect_sender = command_tx.clone();
    ui.on_auto_reconnect_changed(move |enabled| {
        let _ = reconnect_sender.send(SupervisorCommand::AutoReconnect(enabled));
    });

    let start_sender = command_tx.clone();
    ui.on_start_requested(move |host, port, prefix, count, delay, workers, auth_password| {
        match validate_config(
            host.to_string(),
            port.to_string(),
            prefix.to_string(),
            count.to_string(),
            delay.to_string(),
            workers.to_string(),
            auth_password.to_string(),
        ) {
            Ok(config) => {
                save_settings(&config);
                let _ = start_sender.send(SupervisorCommand::Start(config));
            }
            Err(error) => {
                // The event channel is also consumed by the UI timer.
                let _ = start_sender.send(SupervisorCommand::Reject(error));
            }
        }
    });

    let stop_sender = command_tx.clone();
    ui.on_stop_requested(move || {
        let _ = stop_sender.send(SupervisorCommand::Stop);
    });

    let bot_action_sender = command_tx.clone();
    ui.on_bot_action(move |name, action| {
        let _ = bot_action_sender.send(SupervisorCommand::BotAction {
            name: name.to_string(),
            action: action.to_string(),
        });
    });

    let bot_chat_sender = command_tx.clone();
    ui.on_bot_chat(move |name, message| {
        let _ = bot_chat_sender.send(SupervisorCommand::BotChat {
            name: name.to_string(),
            message: message.to_string(),
        });
    });

    let bulk_action_sender = command_tx.clone();
    ui.on_bulk_action(move |action| {
        let _ = bulk_action_sender.send(SupervisorCommand::BulkAction(action.to_string()));
    });

    let ui_weak = ui.as_weak();
    let mut log_lines = VecDeque::<String>::new();
    let mut bot_states = BTreeMap::<String, String>::new();
    let mut bot_started_at = BTreeMap::<String, Instant>::new();
    let mut bot_logs = BTreeMap::<String, VecDeque<String>>::new();
    let mut bot_paused = BTreeMap::<String, bool>::new();
    let mut bot_reconnects = BTreeMap::<String, u32>::new();
    let mut bot_server = String::from("—");
    let mut total = 0_i32;
    let mut ui_status = String::from("LISTO");
    let mut latest_update_generation = 0_u64;
    let mut system = System::new().ok();
    let pid = Pid::from_u32(std::process::id());

    let mut startup_ack_pending = startup_ack;
    let bot_model = std::rc::Rc::new(VecModel::<BotInfo>::default());
    ui.set_bot_items(bot_model.clone().into());
    let refresh_timer = slint::Timer::default();
    let timer_package = update_package.clone();
    refresh_timer.start(
        slint::TimerMode::Repeated,
        Duration::from_millis(500),
        move || {
            // Acknowledge only from the Slint event loop, after the window has
            // been shown and the UI has started processing its first timer tick.
            if let Some(acknowledgement) = startup_ack_pending.take()
                && let Err(error) = fs::write(&acknowledgement, b"ready")
            {
                log_lines.push_back(format!("No se pudo confirmar el arranque: {error}"));
            }

            while let Ok(event) = event_rx.try_recv() {
                match event {
                    UiEvent::Log(message) => {
                        log_lines.push_back(message);
                        while log_lines.len() > 80 {
                            log_lines.pop_front();
                        }
                    }
                    UiEvent::Started { names, workers, server } => {
                        bot_server = server;
                        ui_status = "CONECTANDO".into();
                        bot_states.clear();
                        bot_started_at.clear();
                        bot_logs.clear();
                        bot_paused.clear();
                        bot_reconnects.clear();
                        total = names.len() as i32;
                        for name in names {
                            bot_logs.insert(name.clone(), VecDeque::new());
                            bot_paused.insert(name.clone(), false);
                            bot_reconnects.insert(name.clone(), 0);
                            bot_states.insert(name, "CONECTANDO".into());
                        }
                        log_lines.push_back(format!("{} bots iniciados en {} trabajador(es).", total, workers));
                    }
                    UiEvent::BotJoined(name) => {
                        let state = bot_states.entry(name.clone()).or_default();
                        *state = "CONECTADO".into();
                        bot_started_at.insert(name.clone(), Instant::now());
                        bot_logs.entry(name.clone()).or_default().push_back("Conexión establecida.".into());
                        log_lines.push_back(format!("{name} ha entrado al servidor."));
                    }
                    UiEvent::BotEnded { name, detail } => {
                        bot_states.insert(name.clone(), "DESCONECTADO".into());
                        bot_started_at.remove(&name);
                        bot_logs.entry(name.clone()).or_default().push_back(detail.clone());
                        log_lines.push_back(format!("{name}: {detail}"));
                    }
                    UiEvent::BotLog { name, message } => {
                        let lines = bot_logs.entry(name.clone()).or_default();
                        lines.push_back(message.clone());
                        while lines.len() > 40 { lines.pop_front(); }
                        log_lines.push_back(format!("[{name}] {message}"));
                    }
                    UiEvent::BotPaused { name, paused } => {
                        bot_paused.insert(name.clone(), paused);
                        bot_logs.entry(name.clone()).or_default().push_back(
                            if paused { "Actividad pausada.".into() } else { "Actividad reanudada.".into() }
                        );
                    }
                    UiEvent::BotStopping(name) => {
                        bot_states.insert(name, "DESCONECTANDO".into());
                    }
                    UiEvent::BotRestarting(name) => {
                        bot_states.insert(name.clone(), "CONECTANDO".into());
                        bot_started_at.remove(&name);
                        bot_paused.insert(name.clone(), false);
                    }
                    UiEvent::BotRestarted(name) => {
                        *bot_reconnects.entry(name.clone()).or_default() += 1;
                        bot_logs.entry(name.clone()).or_default().push_back("Reinicio solicitado.".into());
                    }
                    UiEvent::Stopped { aborted, stuck_workers } => {
                        ui_status = "DETENIDO".into();
                        total = 0;
                        for state in bot_states.values_mut() {
                            *state = "DETENIDO".into();
                        }
                        bot_started_at.clear();
                        for paused in bot_paused.values_mut() { *paused = false; }
                        log_lines.push_back(format!(
                            "Nemesis detenido. Bots abortados: {aborted}. Trabajadores bloqueados: {stuck_workers}."
                        ));
                    }
                    UiEvent::StartRejected(error) => {
                        ui_status = "ERROR".into();
                        log_lines.push_back(format!("No se pudo iniciar: {error}"));
                    }
                    UiEvent::UpdateMessage(message) => {
                        if let Some(window) = ui_weak.upgrade() {
                            window.set_update_status_text(message.into());
                            window.set_update_ready(false);
                        }
                    }
                    UiEvent::UpdateStatus { generation, message } if generation >= latest_update_generation => {
                        latest_update_generation = generation;
                        if let Some(window) = ui_weak.upgrade() { window.set_update_status_text(message.into()); window.set_update_ready(false); }
                    }
                    UiEvent::UpdateStatus { .. } => {}
                    UiEvent::UpdateDownloaded { generation, version, path, sha256 } if generation >= latest_update_generation => {
                        latest_update_generation = generation;
                        if let Ok(mut slot) = timer_package.lock()
                            && let Some(previous) = slot.replace(DownloadedUpdate {
                                version: version.clone(),
                                path,
                                sha256,
                            })
                        {
                            let _ = fs::remove_file(previous.path);
                        }
                        if let Some(window) = ui_weak.upgrade() {
                            window.set_update_status_text(format!("Nueva versión {version} descargada y verificada. Lista para instalar.").into());
                            window.set_update_ready(true);
                        }
                    }
                    UiEvent::UpdateDownloaded { path, .. } => { let _ = fs::remove_file(path); }
                }
            }

            // Recorta todos los registros (antes crecían sin límite).
            while log_lines.len() > 80 {
                log_lines.pop_front();
            }
            for lines in bot_logs.values_mut() {
                while lines.len() > 40 {
                    lines.pop_front();
                }
            }

            let online = bot_states.values().filter(|s| *s == "CONECTADO").count();
            if total > 0 && ui_status != "ERROR" {
                ui_status = if online > 0 {
                    "EN LÍNEA"
                } else if bot_states.values().any(|s| s == "CONECTANDO") {
                    "CONECTANDO"
                } else {
                    "DESCONECTADO"
                }
                .into();
            }

            if let Some(system) = system.as_mut() {
                system.refresh_processes(ProcessesToUpdate::Some(&[pid]), true);
            }
            let (cpu, memory) = match system.as_ref().and_then(|system| system.process(pid)) {
                Some(process) => (
                    format!("{:.1}%", process.cpu_usage()),
                    format!("{:.0} MB", process.memory() as f64 / 1_048_576.0),
                ),
                None => ("0.0%".into(), "0 MB".into()),
            };

            if let Some(window) = ui_weak.upgrade() {
                window.set_status_text(ui_status.clone().into());
                window.set_online_count_text(online.to_string().into());
                window.set_total_count_text(total.to_string().into());
                window.set_cpu_text(cpu.into());
                window.set_memory_text(memory.into());
                window.set_bot_list_text(
                    bot_states
                        .iter()
                        .map(|(name, state)| format!("{name:<16}  {state}"))
                        .collect::<Vec<_>>()
                        .join("\n")
                        .into(),
                );
                let bot_items = bot_states.iter().map(|(name, state)| {
                    let uptime = bot_started_at.get(name)
                        .map(|started| {
                            let seconds = started.elapsed().as_secs();
                            let hours = seconds / 3600;
                            let minutes = (seconds % 3600) / 60;
                            let secs = seconds % 60;
                            format!("{hours:02}:{minutes:02}:{secs:02}")
                        })
                        .unwrap_or_else(|| "—".into());
                    let logs = bot_logs.get(name)
                        .map(|items| items.iter().cloned().collect::<Vec<_>>().join("\n"))
                        .unwrap_or_default();
                    BotInfo {
                        name: name.clone().into(),
                        state: state.clone().into(),
                        ping: "No disponible".into(),
                        server: bot_server.clone().into(),
                        uptime: uptime.into(),
                        reconnects: bot_reconnects.get(name).copied().unwrap_or(0).to_string().into(),
                        last_event: bot_logs.get(name).and_then(|items| items.back()).cloned().unwrap_or_else(|| "Sin eventos".into()).into(),
                        logs: logs.into(),
                        paused: bot_paused.get(name).copied().unwrap_or(false),
                    }
                }).collect::<Vec<_>>();
                // Actualiza filas en el mismo modelo: recrearlo borraba el
                // texto del chat y el scroll de cada tarjeta cada 500 ms.
                let same_rows = bot_model.row_count() == bot_items.len()
                    && bot_items.iter().enumerate().all(|(i, item)| {
                        bot_model.row_data(i).is_some_and(|old| old.name == item.name)
                    });
                if same_rows {
                    for (i, item) in bot_items.into_iter().enumerate() {
                        if bot_model.row_data(i).as_ref() != Some(&item) {
                            bot_model.set_row_data(i, item);
                        }
                    }
                } else {
                    bot_model.set_vec(bot_items);
                }
                window.set_log_text(log_lines.iter().cloned().collect::<Vec<_>>().join("\n").into());
            }
        },
    );

    // Show the actual application window before acknowledging a successful
    // update. The first UI timer tick sends the acknowledgement to the helper.
    ui.show()?;
    let event_loop_result = slint::run_event_loop();
    let hide_result = ui.hide();
    event_loop_result?;
    hide_result?;
    if let Ok(mut slot) = update_package.lock()
        && let Some(update) = slot.take()
    {
        let _ = fs::remove_file(update.path);
    }
    let _ = command_tx.send(SupervisorCommand::Shutdown);
    let _ = supervisor.join();
    Ok(())
}
