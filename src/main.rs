#![cfg_attr(target_os = "windows", windows_subsystem = "windows")]

use ghast::{Account, Behavior, BotHandle, Client, ClientError, GameVersion, SessionEnd, Swarm, TickContext};
use slint::ComponentHandle;
use std::collections::{BTreeMap, VecDeque};
use std::net::IpAddr;
use std::path::PathBuf;
use std::process::Command;
use std::sync::{Arc, Mutex};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{self, Receiver, Sender};
use std::thread;
use std::time::Duration;
use sysinfo::{Pid, ProcessesToUpdate, System};

slint::include_modules!();

const MAX_BOTS: usize = 100;
const MAX_USERNAME_LENGTH: usize = 16;

#[derive(Debug)]
struct BotConfig {
    host: String,
    port: u16,
    prefix: String,
    count: usize,
    join_delay_ms: u64,
    workers: usize,
}

enum SupervisorCommand {
    Start(BotConfig),
    Reject(String),
    Stop,
    Shutdown,
}

enum UiEvent {
    Log(String),
    Started { names: Vec<String>, workers: usize },
    BotJoined(String),
    BotEnded { name: String, detail: String },
    Stopped { aborted: usize, stuck_workers: usize },
    StartRejected(String),
    UpdateMessage(String),
    UpdateStatus { generation: u64, message: String },
    UpdateDownloaded { generation: u64, version: String, path: PathBuf },
}

struct AfkBehavior {
    name: String,
    events: Sender<UiEvent>,
    join_reported: bool,
    dead_ticks: u32,
}

impl AfkBehavior {
    fn new(name: String, events: Sender<UiEvent>) -> Self {
        Self {
            name,
            events,
            join_reported: false,
            dead_ticks: 0,
        }
    }
}

impl Behavior for AfkBehavior {
    fn name(&self) -> &str {
        "nemesis-afk"
    }

    fn tick(&mut self, ctx: &mut TickContext<'_>) {
        if !self.join_reported {
            let _ = self.events.send(UiEvent::BotJoined(self.name.clone()));
            self.join_reported = true;
        }

        if ctx.is_dead() {
            self.dead_ticks = self.dead_ticks.saturating_add(1);
            if self.dead_ticks == 20 {
                ctx.respawn();
            }
        } else {
            self.dead_ticks = 0;
        }
    }
}

struct ActiveSwarm {
    swarm: Swarm,
    handles: Vec<(String, BotHandle<Result<SessionEnd, ClientError>>)>,
}

fn validate_config(
    host: String,
    port: String,
    prefix: String,
    count: String,
    delay: String,
    workers: String,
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
    })
}

fn endpoint(host: &str, port: u16) -> String {
    match host.parse::<IpAddr>() {
        Ok(IpAddr::V6(_)) => format!("[{host}]:{port}"),
        _ => format!("{host}:{port}"),
    }
}

fn build_swarm(config: BotConfig, events: &Sender<UiEvent>) -> Result<ActiveSwarm, String> {
    let target = endpoint(&config.host, config.port);
    let mut clients = Vec::with_capacity(config.count);
    let mut names = Vec::with_capacity(config.count);
    let shared_chunks = ghast::world::SharedChunks::new();

    for index in 1..=config.count {
        let name = format!("{}{index}", config.prefix);
        let account = Account::offline(&name).map_err(|e| {
            format!("No se pudo preparar la identidad offline de {name}: {e}")
        })?;
        let address = target
            .parse()
            .map_err(|e| format!("Dirección de servidor no válida: {e}"))?;
        let client = Client::new(address, GameVersion::V26_3, account).shared_chunks(&shared_chunks);
        names.push(name.clone());
        clients.push((name, client));
    }

    let swarm = Swarm::builder()
        .workers(config.workers)
        .join_delay(Duration::from_millis(config.join_delay_ms))
        .thread_name("nemesis-swarm")
        .build()
        .map_err(|e| format!("No se pudieron iniciar los trabajadores de Ghast: {e}"))?;

    let _ = events.send(UiEvent::Started {
        names,
        workers: config.workers,
    });

    let mut handles = Vec::with_capacity(clients.len());
    for (name, client) in clients {
        let bot_name = name.clone();
        let bot_events = events.clone();
        let handle = swarm.spawn(move |bot| async move {
            let mut behavior = AfkBehavior::new(bot_name.clone(), bot_events.clone());
            let result = client.run_until(&mut behavior, bot.stopped()).await;
            let detail = match &result {
                Ok(end) => format!("Sesión finalizada: {end:?}"),
                Err(error) => format!("Error de conexión: {error}"),
            };
            let _ = bot_events.send(UiEvent::BotEnded {
                name: bot_name,
                detail,
            });
            result
        });
        handles.push((name, handle));
    }

    Ok(ActiveSwarm { swarm, handles })
}

fn stop_active(active: ActiveSwarm, events: &Sender<UiEvent>) {
    let ActiveSwarm { swarm, handles } = active;
    let report = swarm.shutdown(Duration::from_secs(5));
    // `Swarm::shutdown` already waits for normal exits and aborts the remaining
    // async tasks. Dropping the handles is intentional: a worker blocked inside
    // a bot can be detached by Ghast, so joining it here could freeze the UI.
    drop(handles);
    let _ = events.send(UiEvent::Stopped {
        aborted: report.aborted,
        stuck_workers: report.stuck_workers,
    });
}

fn supervisor_loop(commands: Receiver<SupervisorCommand>, events: Sender<UiEvent>) {
    let mut active: Option<ActiveSwarm> = None;

    while let Ok(command) = commands.recv() {
        match command {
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

                match build_swarm(config, &events) {
                    Ok(swarm) => {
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

fn run_powershell(script: &str) -> Result<String, String> {
    let mut powershell = Command::new("powershell.exe");
    powershell.args([
        "-NoProfile",
        "-NonInteractive",
        "-ExecutionPolicy",
        "Bypass",
        "-Command",
        script,
    ]);
    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt;
        powershell.creation_flags(0x08000000);
    }
    let output = powershell
        .output()
        .map_err(|error| format!("No se pudo iniciar PowerShell: {error}"))?;
    if !output.status.success() {
        let error = String::from_utf8_lossy(&output.stderr).trim().to_owned();
        return Err(if error.is_empty() { "PowerShell no pudo completar la operación.".into() } else { error });
    }
    Ok(String::from_utf8_lossy(&output.stdout).trim().to_owned())
}

fn parse_version(value: &str) -> Option<(u64, u64, u64)> {
    let value = value.strip_prefix('v').unwrap_or(value);
    let mut parts = value.split('.');
    let major = parts.next()?.parse().ok()?;
    let minor = parts.next()?.parse().ok()?;
    let patch = parts.next()?.parse().ok()?;
    if parts.next().is_some() { return None; }
    Some((major, minor, patch))
}

fn check_for_updates(generation: u64, events: Sender<UiEvent>) {
    let script = format!(r#"
$ErrorActionPreference = 'Stop'
$headers = @{{ 'User-Agent' = 'Nemesis-Updater' }}
$release = Invoke-RestMethod -Uri 'https://api.github.com/repos/{}/releases/latest' -Headers $headers
$tag = [string]$release.tag_name
$asset = $release.assets | Where-Object {{ $_.name -eq 'Nemesis.exe' }} | Select-Object -First 1
if (-not $asset) {{ throw 'La última Release no contiene el archivo Nemesis.exe.' }}
$url = [string]$asset.browser_download_url
if (-not $url.StartsWith('https://github.com/{}/releases/download/')) {{ throw 'La URL del ejecutable no pertenece al repositorio oficial.' }}
$temp = Join-Path ([System.IO.Path]::GetTempPath()) ('Nemesis-update-' + [guid]::NewGuid().ToString() + '.exe')
Invoke-WebRequest -Uri $url -Headers $headers -OutFile $temp
Write-Output ($tag + '|' + $temp)
"#, GITHUB_REPO, GITHUB_REPO);
    let result = run_powershell(&script).and_then(|output| {
        let (tag, path) = output.rsplit_once('|').ok_or_else(|| "GitHub devolvió una respuesta de actualización no válida.".to_string())?;
        let latest = parse_version(tag).ok_or_else(|| format!("La versión publicada '{tag}' no tiene un formato válido."))?;
        let current = parse_version(env!("CARGO_PKG_VERSION")).ok_or_else(|| "La versión instalada no tiene un formato válido.".to_string())?;
        if latest <= current {
            let _ = std::fs::remove_file(path);
            return Err(format!("AL_DIA|{}", tag.trim_start_matches('v')));
        }
        let path = PathBuf::from(path);
        if !path.is_file() { return Err("La descarga no se ha guardado correctamente.".into()); }
        Ok((tag.trim_start_matches('v').to_owned(), path))
    });
    match result {
        Ok((version, path)) => {
            let _ = events.send(UiEvent::UpdateDownloaded { generation, version, path });
        }
        Err(message) if message.starts_with("AL_DIA|") => {
            let version = message.trim_start_matches("AL_DIA|");
            let _ = events.send(UiEvent::UpdateStatus {
                generation,
                message: format!("Ya tienes la última versión ({version})."),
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

fn install_update(path: PathBuf, events: Sender<UiEvent>, commands: Sender<SupervisorCommand>) {
    let current_exe = match std::env::current_exe() {
        Ok(path) => path,
        Err(error) => { let _ = events.send(UiEvent::UpdateMessage(format!("No se pudo localizar Nemesis.exe: {error}"))); return; }
    };
    let current = current_exe.to_string_lossy().to_string();
    let downloaded = path.to_string_lossy().to_string();
    let pid = std::process::id();
    let script = format!(r#"
$ErrorActionPreference = 'Stop'
$processId = {pid}
$source = '{downloaded}'
$destination = '{current}'
while (Get-Process -Id $processId -ErrorAction SilentlyContinue) {{ Start-Sleep -Milliseconds 400 }}
Move-Item -LiteralPath $source -Destination $destination -Force
Start-Process -FilePath $destination
"#, pid=pid, downloaded=downloaded.replace('\'', "''"), current=current.replace('\'', "''"));
    let mut updater = Command::new("powershell.exe");
    updater.args(["-NoProfile", "-NonInteractive", "-ExecutionPolicy", "Bypass", "-Command", &script]);
    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt;
        updater.creation_flags(0x08000000);
    }
    let launch = updater.spawn();
    match launch {
        Ok(_) => {
            let _ = events.send(UiEvent::UpdateMessage("Instalando la actualización y reiniciando Nemesis...".into()));
            let _ = commands.send(SupervisorCommand::Shutdown);
            slint::quit_event_loop().ok();
        }
        Err(error) => { let _ = events.send(UiEvent::UpdateMessage(format!("No se pudo iniciar la instalación: {error}"))); }
    }
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let ui = MainWindow::new()?;
    ui.set_version_text(format!("Versión {}", env!("CARGO_PKG_VERSION")).into());
    let (command_tx, command_rx) = mpsc::channel::<SupervisorCommand>();
    let (event_tx, event_rx) = mpsc::channel::<UiEvent>();
    let update_path = Arc::new(Mutex::new(None::<PathBuf>));
    let update_generation = Arc::new(AtomicU64::new(0));

    let check_events = event_tx.clone();
    let check_generation = update_generation.clone();
    let check_path = update_path.clone();
    ui.on_check_updates_requested(move || {
        let generation = check_generation.fetch_add(1, Ordering::Relaxed) + 1;
        if let Ok(mut slot) = check_path.lock()
            && let Some(path) = slot.take()
        {
            let _ = std::fs::remove_file(path);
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
    let install_path = update_path.clone();
    ui.on_install_update_requested(move || {
        let path = install_path.lock().ok().and_then(|mut slot| slot.take());
        if let Some(path) = path {
            install_update(path, install_events.clone(), install_commands.clone());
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

    let start_sender = command_tx.clone();
    ui.on_start_requested(move |host, port, prefix, count, delay, workers| {
        match validate_config(
            host.to_string(),
            port.to_string(),
            prefix.to_string(),
            count.to_string(),
            delay.to_string(),
            workers.to_string(),
        ) {
            Ok(config) => {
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

    let ui_weak = ui.as_weak();
    let mut log_lines = VecDeque::<String>::new();
    let mut bot_states = BTreeMap::<String, String>::new();
    let mut online = 0_i32;
    let mut total = 0_i32;
    let mut ui_status = String::from("LISTO");
    let mut latest_update_generation = 0_u64;
    let mut system = System::new();
    let pid = Pid::from_u32(std::process::id());

    let refresh_timer = slint::Timer::default();
    refresh_timer.start(
        slint::TimerMode::Repeated,
        Duration::from_millis(500),
        move || {
            while let Ok(event) = event_rx.try_recv() {
                match event {
                    UiEvent::Log(message) => {
                        log_lines.push_back(message);
                        while log_lines.len() > 80 {
                            log_lines.pop_front();
                        }
                    }
                    UiEvent::Started { names, workers } => {
                        ui_status = "CONECTANDO".into();
                        bot_states.clear();
                        total = names.len() as i32;
                        online = 0;
                        for name in names {
                            bot_states.insert(name, "CONECTANDO".into());
                        }
                        log_lines.push_back(format!("{} bots iniciados en {} trabajador(es).", total, workers));
                    }
                    UiEvent::BotJoined(name) => {
                        ui_status = "EN LÍNEA".into();
                        let state = bot_states.entry(name.clone()).or_default();
                        if state != "CONECTADO" {
                            online += 1;
                        }
                        *state = "CONECTADO".into();
                        log_lines.push_back(format!("{name} ha entrado al servidor."));
                    }
                    UiEvent::BotEnded { name, detail } => {
                        if bot_states.get(&name).is_some_and(|state| state == "CONECTADO") {
                            online = (online - 1).max(0);
                        }
                        bot_states.insert(name.clone(), "DESCONECTADO".into());
                        if online == 0 { ui_status = "DESCONECTADO".into(); }
                        log_lines.push_back(format!("{name}: {detail}"));
                    }
                    UiEvent::Stopped { aborted, stuck_workers } => {
                        ui_status = "DETENIDO".into();
                        online = 0;
                        total = 0;
                        for state in bot_states.values_mut() {
                            *state = "DETENIDO".into();
                        }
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
                    UiEvent::UpdateDownloaded { generation, version, path } if generation >= latest_update_generation => {
                        latest_update_generation = generation;
                        if let Ok(mut slot) = update_path.lock()
                            && let Some(previous) = slot.replace(path)
                        {
                            let _ = std::fs::remove_file(previous);
                        }
                        if let Some(window) = ui_weak.upgrade() {
                            window.set_update_status_text(format!("Nueva versión {version} descargada. Lista para instalar.").into());
                            window.set_update_ready(true);
                        }
                    }
                    UiEvent::UpdateDownloaded { path, .. } => { let _ = std::fs::remove_file(path); }
                }
            }

            system.refresh_processes(ProcessesToUpdate::Some(&[pid]), true);
            let (cpu, memory) = match system.process(pid) {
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
                window.set_log_text(log_lines.iter().cloned().collect::<Vec<_>>().join("\n").into());
            }
        },
    );

    ui.run()?;
    let _ = command_tx.send(SupervisorCommand::Shutdown);
    let _ = supervisor.join();
    Ok(())
}
