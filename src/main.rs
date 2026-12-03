#![cfg_attr(target_os = "windows", windows_subsystem = "windows")]

use ghast::{Account, Behavior, BotHandle, Client, ClientError, GameVersion, SessionEnd, Swarm, TickContext};
use slint::ComponentHandle;
use std::collections::{BTreeMap, VecDeque};
use std::net::IpAddr;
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
    let report = active.swarm.shutdown(Duration::from_secs(5));
    for (_name, handle) in active.handles {
        let _ = handle.join_blocking();
    }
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

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let ui = MainWindow::new()?;
    ui.set_version_text(format!("Versión {}", env!("CARGO_PKG_VERSION")).into());
    let (command_tx, command_rx) = mpsc::channel::<SupervisorCommand>();
    let (event_tx, event_rx) = mpsc::channel::<UiEvent>();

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
