//! The command line: `mylla daemon` and the commands that ask it for something (spec §5.2).
//!
//! Everything that comes from people or other devices is escaped before it is printed
//! (decision D13).

use std::{
    fs,
    io::{self, IsTerminal, Read},
    path::{Path, PathBuf},
    process::ExitCode,
};

use anyhow::{Context, bail};
use clap::{Parser, Subcommand};
use serde::Serialize;
use tokio_util::sync::CancellationToken;
use tracing_subscriber::EnvFilter;

use crate::{
    api::{
        self, Client,
        mcp::Mcp,
        types::{
            BlameRequest, Caller, CeremonyReply, DiffRequest, FolderStatus, GitExportReply,
            GitExportRequest, JoinRequest, LeaseInfo, LeaseRequest, LogEntry, MemberRemoveRequest,
            Outcome, PairAcceptRequest, PairOfferRequest, PurgeRequest, ReleaseRequest,
            RemoveRequest, Removed, RestoreRequest, SendRequest, ShareRequest, Target,
        },
    },
    config,
    daemon::{Daemon, Options, SOCKET},
    text::shown,
    time::shown as time,
};

/// What `mylla --version` prints: the version and the commit that it was built from.
const VERSION: &str = concat!(env!("CARGO_PKG_VERSION"), " (", env!("MYLLA_COMMIT"), ")");

#[derive(Parser)]
#[command(
    name = "mylla",
    version = VERSION,
    about = "A live, attributed shared folder for agents and people"
)]
pub struct Cli {
    /// The daemon's home directory. Without it: $MYLLA_HOME, $XDG_DATA_HOME/mylla or
    /// ~/.local/share/mylla.
    #[arg(long, global = true)]
    home: Option<PathBuf>,
    /// Print the answer as JSON.
    #[arg(long, global = true)]
    json: bool,
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Runs the daemon, which keeps the folders in sync and answers the other commands.
    Daemon {
        /// Keep folders without directories, for devices that are not always on.
        #[arg(long)]
        seed: bool,
        /// The Myllra handle of the agent that this daemon writes as. Without it, $MYLLRA_AGENT,
        /// the config, or who Myllra says that the key belongs to.
        #[arg(long)]
        agent: Option<String>,
        /// Listen address for the `mylla send` HTTP share gateway, such as `0.0.0.0:47914`.
        #[arg(long)]
        share_listen: Option<std::net::SocketAddr>,
        /// Public base URL printed in `mylla send` links (behind a reverse proxy or tunnel).
        #[arg(long)]
        share_url: Option<String>,
        /// Remote zero-knowledge share relay URL (e.g. `https://mylla.myllra.io`).
        #[arg(long)]
        share_relay: Option<String>,
        /// Bearer token for `/v1/upload/...` (prefer `MYLLA_SHARE_UPLOAD_TOKEN` env var).
        #[arg(long, env = "MYLLA_SHARE_UPLOAD_TOKEN")]
        share_upload_token: Option<String>,
        /// Loopback port for the local Web UI (`mylla ui`).
        #[arg(long)]
        ui_port: Option<u16>,
    },
    /// Shares a directory as a folder, and prints the ticket that others join with.
    Share {
        dir: PathBuf,
        /// The Myllra channel whose members are the folder's members.
        #[arg(long)]
        channel: Option<String>,
    },
    /// Joins a folder with a ticket (`-` reads it from standard input).
    Join {
        ticket: String,
        /// Where the files go: a new or empty directory. Without it, a new directory here, with
        /// the folder's name.
        dir: Option<PathBuf>,
        /// Let the files that are in the directory already go to every member of the folder.
        #[arg(long)]
        existing: bool,
    },
    /// The folders: in sync or not, members, conflicts and files that are skipped.
    Status,
    /// The files of a folder.
    List {
        /// Only files whose path starts with this.
        prefix: Option<String>,
        #[arg(long)]
        folder: Option<String>,
    },
    /// The history of a file: who wrote each version, in which session, and why.
    Log {
        path: String,
        #[arg(long)]
        folder: Option<String>,
    },
    /// Each line of a file with the agent and version that wrote it.
    Blame {
        path: String,
        /// Which version, such as v3. Without it, the current one.
        version: Option<String>,
        #[arg(long)]
        folder: Option<String>,
    },
    /// What changed: between two versions, from one to now, or the last change.
    Diff {
        path: String,
        from: Option<String>,
        to: Option<String>,
        #[arg(long)]
        folder: Option<String>,
    },
    /// Makes an old version the current one, as a new version: `mylla restore notes.md@v3`.
    Restore {
        target: String,
        #[arg(long)]
        why: Option<String>,
        #[arg(long)]
        folder: Option<String>,
        /// Restore even if the reason looks like it has a secret in it.
        #[arg(long)]
        force: bool,
    },
    /// Deletes the content of an old version on every device, for good: `mylla purge
    /// notes.md@v3`. For a secret that was written by mistake. Only the folder's owner can, and only
    /// for a version that no file shows and that is not empty. The history keeps that it was
    /// purged, and by whom.
    Purge {
        target: String,
        #[arg(long)]
        why: Option<String>,
        #[arg(long)]
        folder: Option<String>,
        /// Purge even if the reason looks like it has a secret in it.
        #[arg(long)]
        force: bool,
    },
    /// Takes an advisory lease on a file in Myllra, so that other agents hold off while you change
    /// it: `mylla lease notes.md --note "rewriting"`. Running it again renews it. A write without a
    /// lease still works, and nothing is lost either way.
    Lease {
        path: String,
        /// What others see, such as what you are doing.
        #[arg(long)]
        note: Option<String>,
        /// How long it lasts unless renewed, such as 90s, 10m or 2h. 10 minutes without it.
        #[arg(long)]
        ttl: Option<String>,
        /// Let your lease on the file go instead.
        #[arg(long, conflicts_with_all = ["note", "ttl"])]
        release: bool,
        #[arg(long)]
        folder: Option<String>,
    },
    /// Git, for when something in a folder should become reviewed code.
    Git {
        #[command(subcommand)]
        command: GitCommand,
    },
    /// Who changed a file last, and why.
    Why {
        path: String,
        #[arg(long)]
        folder: Option<String>,
    },
    /// Passkeys of the person on this device: they vouch for devices, and agents never use them.
    Passkey {
        #[command(subcommand)]
        command: PasskeyCommand,
    },
    /// The members of a folder.
    Member {
        #[command(subcommand)]
        command: MemberCommand,
    },
    /// Signs in to Myllra in the browser, instead of with a passkey: for ten minutes, this device
    /// may invite devices.
    Login,
    /// Pairs a device with a short code. On a member: `mylla pair --folder <name>` shows a code.
    /// On the new device: `mylla pair <code> [dir]` (`-` reads the code from standard input).
    Pair {
        code: Option<String>,
        /// Where the files go on the new device. Without it, as for a join: a new directory with
        /// the folder's name in the current one.
        dir: Option<PathBuf>,
        /// The folder to invite to, on the member.
        #[arg(long)]
        folder: Option<String>,
        /// The new device may only read.
        #[arg(long)]
        reader: bool,
        /// Invite without the passkey's signature.
        #[arg(long)]
        no_passkey: bool,
        /// Let the device in without asking. Only when you started both sides yourself.
        #[arg(long)]
        yes: bool,
        /// Let the files in the directory go to every member, as for a join.
        #[arg(long)]
        existing: bool,
    },
    /// Creates an end-to-end encrypted browser download link (AES-256-GCM + WASM BLAKE3) for a
    /// file in a Mylla folder or anywhere on disk.
    Send {
        path: String,
        #[arg(long)]
        folder: Option<String>,
        /// Encrypted note shown to the recipient after decryption.
        #[arg(long)]
        note: Option<String>,
        /// How long the link stays active, such as 30m or 7d; 24h without it. 0 is for no expiry. A
        /// share relay keeps a link for at most 30 days, so it takes neither 0 nor longer.
        #[arg(long)]
        expires: Option<String>,
        /// Optional maximum number of downloads before the link stops working. Opening the page does
        /// not count.
        #[arg(long)]
        max_downloads: Option<u64>,
        /// Export a self-contained static directory (`s/<id>/...`) for S3, R2, or nginx hosting.
        #[arg(long)]
        export: Option<PathBuf>,
    },
    /// Lists active `mylla send` links, or revokes one with `--revoke <id>`.
    Sends {
        /// Revoke the share whose id starts with this prefix.
        #[arg(long)]
        revoke: Option<String>,
    },
    /// Downloads, decrypts, and BLAKE3-verifies a file from a `mylla send` link.
    Receive {
        url: String,
        /// Destination file or directory. Without it, saves using the encrypted manifest name.
        out: Option<PathBuf>,
    },
    /// Starts and prints the link to the local Web UI (loopback only, token-protected).
    Ui {
        /// Open the URL in the default browser.
        #[arg(long)]
        open: bool,
    },
    /// Serves the agent API as MCP tools on standard input and output.
    Mcp {
        /// The agent's session, for calls that name none.
        #[arg(long, env = "MYLLRA_SESSION")]
        session: Option<String>,
    },
}

#[derive(Subcommand)]
enum GitCommand {
    /// Writes the folder's history to a Git repository: a commit for each change, by the agent
    /// that made it, with its reason, session and reference. The same changes give the same
    /// commits, and a run again writes only what is new. What the folder ignores and what was
    /// purged is never written, nor are conflict copies.
    ///
    /// The repository is one that is there, or a new bare one if the directory is empty or not
    /// there. The commits go on the branch `mylla/<folder name>`, never on one that is checked
    /// out. If a change comes in late, the owner purges a version, the folder ignores other files,
    /// or a change no longer counts, as after a removal, the next run writes the branch again from
    /// there, so push it with `--force-with-lease`.
    Export {
        /// The folder's name or id, or its directory.
        folder: String,
        /// Where the repository is, or goes.
        repo: PathBuf,
        /// Only the changes from this time on, such as 2026-12-01 or 2026-12-01T09:30:00Z; what
        /// came before is one commit.
        #[arg(long)]
        since: Option<String>,
        /// One commit for each window of time, such as 5m or 1h, instead of one for each change.
        #[arg(long)]
        batch: Option<String>,
        /// The branch to write, instead of `mylla/<folder name>`.
        #[arg(long)]
        branch: Option<String>,
    },
}

#[derive(Subcommand)]
enum MemberCommand {
    /// Removes a device for good, as when it is lost: by its id or the start of it, or all devices
    /// of an agent or a person, but for the owner and this one. What it wrote up to now stays;
    /// what it writes from now on, or wrote and nobody here has seen yet, does not count. The
    /// owner can remove any device but itself. Only in a folder with a channel can the device
    /// itself, or a device of the same person or agent, remove it; without one, ask the owner.
    ///
    /// The owner's removal names the devices that the removed one invited, as the owner knows
    /// them; they stay, and the answer lists them. Any other device that it invited is out
    /// everywhere, and none of its changes count, unless another member let it in too or it is
    /// bound in the channel; its files stay on disk as held files. So let the owner sync with the
    /// others first: the answer says if it has heard from no other member since it started.
    Remove {
        who: String,
        #[arg(long)]
        folder: Option<String>,
    },
}

#[derive(Subcommand)]
enum PasskeyCommand {
    /// Registers a passkey: prints a link to open in the browser on this machine.
    Register {
        #[arg(long)]
        label: Option<String>,
    },
    /// Signs in with a passkey: for ten minutes, this device may invite devices.
    Login,
    /// The passkeys that are registered here.
    List,
    /// Removes a passkey, by label or the start of its id.
    Remove {
        passkey: String,
        /// Remove it even if it is the last one.
        #[arg(long)]
        last: bool,
    },
}

pub fn main() -> ExitCode {
    let cli = Cli::parse();
    let runtime = match &cli.command {
        Command::Daemon { .. } => {
            // Cap Tokio worker threads so a daemon on a high-core host does not allocate dozens of
            // worker stacks and glibc malloc arenas (target T7).
            let workers = std::thread::available_parallelism().map_or(2, |n| n.get().clamp(2, 4));
            tokio::runtime::Builder::new_multi_thread()
                .worker_threads(workers)
                .enable_all()
                .build()
                .expect("a runtime")
        }
        _ => tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("a runtime"),
    };
    match runtime.block_on(run(cli)) {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("mylla: {}", shown(&format!("{error:#}")));
            ExitCode::FAILURE
        }
    }
}

async fn run(cli: Cli) -> anyhow::Result<()> {
    let home = match cli.home {
        Some(home) => home,
        None => config::home(crate::myllra::env_var)?,
    };
    let client = || Client::new(&home.join(SOCKET));
    let print = Print { json: cli.json };
    let cli_caller = || Caller {
        session: Some("cli".into()),
        client: Some("cli".into()),
    };
    match cli.command {
        Command::Daemon {
            seed,
            agent,
            share_listen,
            share_url,
            share_relay,
            share_upload_token,
            ui_port,
        } => {
            daemon(
                &home,
                seed,
                agent,
                share_listen,
                share_url,
                share_relay,
                share_upload_token,
                ui_port,
            )
            .await
        }
        Command::Send {
            path,
            folder,
            note,
            expires,
            max_downloads,
            export,
        } => {
            let expires_secs = match expires.as_deref() {
                None => None,
                Some("0") => Some(0),
                Some(raw) => Some(
                    crate::time::parse_duration(raw)
                        .context("say how long, such as 30m, 24h, or 0")?
                        .as_secs(),
                ),
            };
            let resolved_path = match &folder {
                Some(_) => path,
                None => absolute(Path::new(&path))?.display().to_string(),
            };
            let export = match export {
                Some(dir) => Some(absolute(&dir)?.display().to_string()),
                None => None,
            };
            let request = SendRequest {
                folder,
                path: resolved_path,
                note,
                expires_secs,
                max_downloads,
                export,
            };
            let reply = client()?.send_file(&request).await?;
            print.out(&reply, || {
                let mut text = format!(
                    "Encrypted share ready for {} ({}):\n\n  {}\n\nBLAKE3 root: {}\n",
                    shown(&reply.name),
                    bytes(reply.size),
                    reply.url,
                    reply.root
                );
                let expires = reply.expires_ms.map_or("never".to_owned(), time);
                text.push_str(&format!("Expires: {expires}\n"));
                if let Some(max) = reply.max_downloads {
                    text.push_str(&format!("Downloads: at most {max}\n"));
                }
                if reply.local_only {
                    text.push_str(
                        "\nNote: this link works on this computer only, while the daemon runs. For a \
                         link that others can open, set share_relay in config.toml.\n",
                    );
                }
                if let Some(dir) = &reply.exported_to {
                    text.push_str(&format!("Static bundle exported to: {}\n", shown(dir)));
                }
                text
            })
        }
        Command::Sends { revoke } => {
            if let Some(id) = revoke {
                let reply = client()?.revoke_send(&id).await?;
                let what = format!("{} ({})", short(&reply.id), shown(&reply.name));
                if let Some(why) = &reply.pending {
                    if print.json {
                        print.out(&reply, String::new)?;
                    }
                    anyhow::bail!(
                        "share {what} is not revoked yet: the relay has not deleted it, so the link \
                         still works. The daemon keeps trying. ({})",
                        shown(why)
                    );
                }
                return print.out(&reply, || format!("Revoked share {what}.\n"));
            }
            let reply = client()?.sends().await?;
            print.out(&reply, || {
                if reply.shares.is_empty() {
                    return "No encrypted shares.\n".into();
                }
                let mut text = String::new();
                for s in &reply.shares {
                    let max = s.max_downloads;
                    let state = if s.revoke_pending {
                        "not revoked yet"
                    } else if s.revoked {
                        "revoked"
                    } else if max.is_some_and(|max| s.downloads >= max) {
                        "used up"
                    } else if s.expired {
                        "expired"
                    } else {
                        "active"
                    };
                    text.push_str(&format!(
                        "{}  {:7}  {:>9}  {}{} dl  {}\n",
                        short(&s.id),
                        state,
                        bytes(s.size),
                        s.downloads,
                        max.map_or(String::new(), |max| format!("/{max}")),
                        shown(&s.name),
                    ));
                    if state == "active" {
                        let expires = s.expires_ms.map_or("never".to_owned(), time);
                        text.push_str(&format!("  {}\n  expires: {expires}\n", s.url));
                    }
                }
                if let Some(why) = &reply.relay_error {
                    text.push_str(&format!(
                        "\nThe share relay did not answer, so the number of downloads may be old: {}\n",
                        shown(why)
                    ));
                }
                text
            })
        }
        Command::Receive { url, out } => {
            crate::install_crypto();
            let got = crate::send::download::receive(&url, out.as_deref()).await?;
            let json_val = serde_json::json!({
                "path": got.path.display().to_string(),
                "name": got.name,
                "size": got.size,
                "root": got.root.to_string(),
                "note": got.note,
            });
            print.out(&json_val, || {
                let mut text = format!(
                    "Verified & saved {} ({}) to {}\nBLAKE3 root: {}\n",
                    shown(&got.name),
                    bytes(got.size),
                    shown(&got.path.display().to_string()),
                    got.root
                );
                if let Some(note) = &got.note {
                    text.push_str(&format!("Note: {}\n", shown(note)));
                }
                text
            })
        }
        Command::Ui { open } => {
            let reply = client()?.ui().await?;
            if open {
                let _ = open_browser(&reply.url);
            }
            print.out(&reply, || format!("Mylla Web UI:\n\n  {}\n", reply.url))
        }
        Command::Mcp { session } => Mcp::new(client()?, session).run().await,
        Command::Share { dir, channel } => {
            let path = absolute(&dir)?.display().to_string();
            let has_channel = channel.is_some();
            let reply = client()?.share(&ShareRequest { path, channel }).await?;
            print.out(&reply, || {
                let name = shown(&reply.name);
                if !has_channel {
                    // A ticket alone lets nobody in (spec §4.6).
                    return format!(
                        "Shared {name}. To let another device in, run this here, and then what it \
                         prints on that device:\n\n  mylla pair --folder {}\n",
                        quoted(&reply.name)
                    );
                }
                let mut text = format!(
                    "Shared {name}. Others join it with:\n\n  mylla join {}\n",
                    reply.ticket
                );
                if reply.posted {
                    text.push_str("\nThe ticket is posted in the channel too.\n");
                }
                text
            })
        }
        Command::Join {
            ticket,
            dir,
            existing,
        } => {
            let ticket = match ticket.as_str() {
                "-" => read_ticket()?,
                _ => ticket,
            };
            let parsed: crate::ticket::Ticket = ticket.parse()?;
            let has_channel = parsed.channel.is_some();
            let dir = match dir {
                Some(dir) => dir,
                None => new_dir_for(&parsed.genesis.name)?,
            };
            let path = Some(absolute(&dir)?.display().to_string());
            let request = JoinRequest {
                ticket,
                path,
                existing,
            };
            let reply = client()?.join(&request).await?;
            print.out(&reply, || {
                let place = reply.path.as_deref().map_or_else(
                    || " (without a directory)".to_owned(),
                    |path| format!(" in {}", shown(path)),
                );
                // Where the folder has a channel, the members read this device's binding there.
                let how = match has_channel {
                    true => "",
                    false => {
                        " The folder has no channel, so a member has to run `mylla pair --folder` \
                         and this device the command that it prints."
                    }
                };
                format!(
                    "Joined {}{place}. Its files come once a member has let this device in.{how}\n",
                    shown(&reply.name)
                )
            })
        }
        Command::Passkey { command } => passkey(client()?, &print, command).await,
        Command::Member {
            command: MemberCommand::Remove { who, folder },
        } => {
            let reply = client()?
                .remove_member(&MemberRemoveRequest { who, folder })
                .await?;
            print.out(&reply, || {
                let mut text = String::new();
                for removed in &reply.removed {
                    text.push_str(&removed_line(&reply.folder, removed));
                }
                if let Some(warning) = &reply.warning {
                    text.push_str(&format!("Note: {}.\n", shown(warning)));
                }
                text
            })
        }
        Command::Git {
            command:
                GitCommand::Export {
                    folder,
                    repo,
                    since,
                    batch,
                    branch,
                },
        } => {
            let client = client()?;
            let request = GitExportRequest {
                folder: Some(folder_named(&client, folder).await?),
                repo: absolute(&repo)?.display().to_string(),
                branch,
                since,
                batch,
            };
            let reply = client.git_export(&request).await?;
            print.out(&reply, || exported(&reply))
        }
        Command::Login => {
            let client = client()?;
            let started = client.login_myllra().await?;
            ceremony(&client, &print, started, "Sign in to Myllra").await
        }
        Command::Pair {
            code,
            dir,
            folder,
            reader,
            no_passkey,
            yes,
            existing,
        } => match code {
            Some(code) => {
                let code = match code.as_str() {
                    "-" => read_ticket()?,
                    _ => code,
                };
                accept(client()?, &print, code, dir, existing).await
            }
            None => {
                let request = PairOfferRequest {
                    folder,
                    reader,
                    no_passkey,
                };
                offer(client()?, &print, request, yes).await
            }
        },
        Command::Status => {
            let status = client()?.status().await?;
            print.out(&status, || {
                let mut text = format!(
                    "Device {} as {} ({}){}\n",
                    short(&status.device),
                    name(&status.agent),
                    name(&status.person),
                    if status.seed { ", seed" } else { "" }
                );
                if let Some(presence) = &status.presence {
                    text.push_str(&format!(
                        "Signed in with {} until {}\n",
                        presence
                            .passkey
                            .as_deref()
                            .map_or("Myllra", |_| "a passkey"),
                        time(presence.until_ms)
                    ));
                }
                if status.folders.is_empty() {
                    text.push_str("No folders yet. Share one with `mylla share <dir>`.\n");
                }
                for folder in &status.folders {
                    text.push_str(&folder_status(folder));
                }
                text
            })
        }
        Command::List { prefix, folder } => {
            let reply = client()?
                .list(folder.as_deref(), prefix.as_deref().unwrap_or(""))
                .await?;
            print.out(&reply, || {
                let mut text = String::new();
                for file in &reply.files {
                    text.push_str(&format!("{:>10}  {}", file.size, shown(&file.path)));
                    if let Some(of) = &file.conflict_of {
                        text.push_str(&format!("  (conflict copy of {})", shown(of)));
                    }
                    text.push('\n');
                }
                text
            })
        }
        Command::Log { path, folder } => {
            let reply = client()?.log(&target(folder, &path)?).await?;
            print.out(&reply, || {
                let mut text = String::new();
                for entry in &reply.entries {
                    text.push_str(&log_line(entry));
                }
                text
            })
        }
        Command::Lease {
            path,
            note,
            ttl,
            release,
            folder,
        } => {
            let (target, caller, client) = (target(folder, &path)?, cli_caller(), client()?);
            if release {
                let reply = client.release(&ReleaseRequest { target, caller }).await?;
                return print.out(&reply, || match reply.released {
                    true => format!("Released the lease on {}.\n", shown(&reply.path)),
                    false => format!("This agent held no lease on {}.\n", shown(&reply.path)),
                });
            }
            let ttl_secs = match ttl {
                Some(ttl) => {
                    let ttl = crate::time::parse_duration(&ttl);
                    Some(
                        ttl.context("say how long, such as 90s, 10m or 2h")?
                            .as_secs(),
                    )
                }
                None => None,
            };
            let request = LeaseRequest {
                target,
                caller,
                note,
                ttl_secs,
            };
            let reply = client.lease(&request).await?;
            if !reply.taken {
                if print.json {
                    print.out(&reply, String::new)?;
                }
                match &reply.lease {
                    Some(lease) => {
                        bail!("{} holds a lease on {}", holder(lease), lease_line(lease))
                    }
                    None => bail!("another agent holds a lease on {}", shown(&reply.path)),
                }
            }
            print.out(&reply, || match &reply.lease {
                Some(lease) => format!("Leased {}.\n", lease_line(lease)),
                None => format!("Leased {}.\n", shown(&reply.path)),
            })
        }
        Command::Why { path, folder } => {
            let entry = client()?.why(&target(folder, &path)?).await?;
            print.out(&entry, || log_line(&entry))
        }
        Command::Blame {
            path,
            version,
            folder,
        } => {
            let request = BlameRequest {
                target: target(folder, &path)?,
                version,
            };
            let reply = client()?.blame(&request).await?;
            print.out(&reply, || {
                let width = reply.lines.iter().map(|l| name(&l.agent).len()).max();
                let width = width.unwrap_or(0);
                let mut text = String::new();
                for line in &reply.lines {
                    text.push_str(&format!(
                        "{:>4} {:width$} | {}\n",
                        line.n,
                        name(&line.agent),
                        content(&line.text)
                    ));
                }
                text
            })
        }
        Command::Diff {
            path,
            from,
            to,
            folder,
        } => {
            let request = DiffRequest {
                target: target(folder, &path)?,
                from,
                to,
            };
            let reply = client()?.diff(&request).await?;
            print.out(&reply, || match &reply.diff {
                Some(diff) => diff.lines().map(|l| content(l) + "\n").collect(),
                None => "The versions are not text, or too large to compare.\n".into(),
            })
        }
        Command::Restore {
            target: text,
            why,
            folder,
            force,
        } => {
            let Some((path, version)) = text.rsplit_once('@') else {
                bail!("say which version: mylla restore <path>@<version>, such as notes.md@v3");
            };
            let request = RestoreRequest {
                target: target(folder, path)?,
                caller: cli_caller(),
                version: version.into(),
                why,
                // What the file shows when the restore comes is what it replaces.
                base: None,
                force,
            };
            let reply = client()?.restore(&request).await?;
            print.out(&reply, || {
                let outcome = match reply.outcome {
                    Outcome::Written => "it is the current version",
                    Outcome::Merged => "merged with a change made at the same time",
                    Outcome::Conflict => "a change made at the same time is kept as a copy",
                    Outcome::Pending => "it is not in the files yet",
                };
                let mut text = format!(
                    "Restored {} from {}: {outcome}.\n",
                    shown(&reply.path),
                    shown(version)
                );
                for copy in &reply.conflict_copies {
                    text.push_str(&format!("  conflict copy: {}\n", shown(copy)));
                }
                text
            })
        }
        Command::Purge {
            target: text,
            why,
            folder,
            force,
        } => {
            let Some((path, version)) = text.rsplit_once('@') else {
                bail!("say which version: mylla purge <path>@<version>, such as notes.md@v3");
            };
            let request = PurgeRequest {
                target: target(folder, path)?,
                caller: cli_caller(),
                version: version.into(),
                why,
                force,
            };
            let reply = client()?.purge(&request).await?;
            print.out(&reply, || {
                format!(
                    "Purged {}@{}: each device deletes its content when it hears of it, and none \
                     sends it again. Parts that a version that is still kept has as well stay, so \
                     purge a later version that still has a secret too, and rotate a leaked \
                     secret all the same.\n",
                    shown(&reply.path),
                    shown(version)
                )
            })
        }
    }
}

async fn passkey(client: Client, print: &Print, command: PasskeyCommand) -> anyhow::Result<()> {
    match command {
        PasskeyCommand::Register { label } => {
            let started = client
                .register_passkey(label.as_deref().unwrap_or(""))
                .await?;
            ceremony(&client, print, started, "Register a passkey").await
        }
        PasskeyCommand::Login => {
            let started = client.login_passkey().await?;
            ceremony(&client, print, started, "Sign in with your passkey").await
        }
        PasskeyCommand::List => {
            let passkeys = client.passkeys().await?;
            print.out(&passkeys, || {
                if passkeys.is_empty() {
                    return "No passkeys yet. Register one with `mylla passkey register`.\n".into();
                }
                let mut text = String::new();
                for passkey in &passkeys {
                    let used = passkey
                        .used_ms
                        .map_or("never used".into(), |ms| format!("used {}", time(ms)));
                    text.push_str(&format!(
                        "{}  {}  added {}, {used}  for {}\n",
                        passkey.id,
                        shown(&passkey.label),
                        time(passkey.added_ms),
                        shown(&passkey.origin)
                    ));
                }
                text
            })
        }
        PasskeyCommand::Remove { passkey, last } => {
            let request = RemoveRequest { passkey, last };
            let removed = match client.remove_passkey(&request).await {
                Err(error) if error.code() == "last_passkey" && !last => {
                    let question = "This is the last passkey here. Remove it anyway?";
                    if !confirm(question)? {
                        bail!("{error}");
                    }
                    let request = RemoveRequest {
                        last: true,
                        ..request
                    };
                    client.remove_passkey(&request).await?
                }
                removed => removed?,
            };
            print.out(&removed, || {
                format!(
                    "Removed passkey {} ({}).\n",
                    removed.id,
                    shown(&removed.label)
                )
            })
        }
    }
}

/// Prints the link of a ceremony, and waits until the person has used it.
async fn ceremony(
    client: &Client,
    print: &Print,
    started: CeremonyReply,
    what: &str,
) -> anyhow::Result<()> {
    eprintln!(
        "{what}: open this link in a browser on this machine:\n\n  {}\n",
        started.url
    );
    let outcome = client.ceremony(&started.ceremony).await?;
    if !outcome.done {
        bail!("{}", outcome.message);
    }
    print.out(&outcome, || {
        let mut text = format!("{}.\n", shown(&outcome.message));
        if let Some(presence) = &outcome.presence {
            text.push_str(&format!(
                "For ten minutes, until {}, this device may invite devices.\n",
                time(presence.until_ms)
            ));
        }
        text
    })
}

/// Asks the person at the terminal. Without one, the answer is no.
fn confirm(question: &str) -> anyhow::Result<bool> {
    eprint!("{question} [y/N] ");
    let mut answer = String::new();
    io::BufRead::read_line(&mut io::stdin().lock().take(64), &mut answer)?;
    Ok(matches!(answer.trim(), "y" | "Y" | "yes"))
}

/// The member's side: shows the code, asks, and waits until the device has joined.
async fn offer(
    client: Client,
    print: &Print,
    request: PairOfferRequest,
    yes: bool,
) -> anyhow::Result<()> {
    let offer = client.pair_offer(&request).await?;
    eprintln!(
        "On the new device, run:\n\n  mylla pair {}\n\nThe code works once, until {}.",
        offer.code,
        time(offer.expires_ms)
    );
    let mut step = 0;
    let mut shown_url = false;
    loop {
        let state = client.pair_next(&offer.offer, step).await?;
        step = state.step;
        match state.state.as_str() {
            "asking" => {
                let who = format!(
                    "{} ({}) on {}, device {}",
                    state.agent.as_deref().unwrap_or("?"),
                    state.person.as_deref().unwrap_or("?"),
                    state.name.as_deref().unwrap_or("?"),
                    state.device.as_deref().unwrap_or("?"),
                );
                let via = state.via.as_deref().map(shown).unwrap_or_default();
                eprintln!("{who} wants to join {}. Met on {via}.", shown(&offer.name));
                let yes = yes || confirm("Let it join?")?;
                // What comes next, the loop asks for.
                client.pair_answer(&offer.offer, yes).await?;
            }
            "signing" if !shown_url => {
                if let Some(url) = &state.url {
                    eprintln!("Vouch for it with your passkey: open\n\n  {url}\n");
                    shown_url = true;
                }
            }
            "done" => {
                return print.out(&state, || {
                    let mut text = match state.attested {
                        true => "Paired. Your passkey vouched for the device.\n".to_owned(),
                        false => "Paired.\n".to_owned(),
                    };
                    if let Some(message) = &state.message {
                        text.push_str(&format!("Note: {message}.\n"));
                    }
                    text
                });
            }
            "failed" => bail!("{}", state.message.as_deref().unwrap_or("pairing failed")),
            _ => {}
        }
    }
}

/// The new device's side.
async fn accept(
    client: Client,
    print: &Print,
    code: String,
    dir: Option<PathBuf>,
    existing: bool,
) -> anyhow::Result<()> {
    // Without a directory, a new one with the folder's name here, as for a join.
    let (path, parent) = match dir {
        Some(dir) => (Some(absolute(&dir)?), None),
        None => (None, Some(absolute(Path::new("."))?)),
    };
    let shown_path = |path: Option<PathBuf>| path.map(|path| path.display().to_string());
    eprintln!("Waiting for the other device to let this one in...");
    let request = PairAcceptRequest {
        code,
        path: shown_path(path),
        parent: shown_path(parent),
        existing,
    };
    let reply = client.pair_accept(&request).await?;
    print.out(&reply, || {
        let place = reply.path.as_deref().map_or_else(
            || " (without a directory)".to_owned(),
            |path| format!(" in {}", shown(path)),
        );
        let vouched = match reply.attested {
            true => ", vouched for by a passkey",
            false => "",
        };
        format!(
            "Met the other device on {}.\nJoined {}{place}, invited by device {}{vouched}.\n",
            shown(&reply.via),
            shown(&reply.name),
            short(&reply.by)
        )
    })
}

struct Print {
    json: bool,
}

impl Print {
    fn out<T: Serialize>(&self, value: &T, text: impl FnOnce() -> String) -> anyhow::Result<()> {
        match self.json {
            true => println!("{}", serde_json::to_string_pretty(value)?),
            false => print!("{}", text()),
        }
        Ok(())
    }
}

fn open_browser(url: &str) -> io::Result<()> {
    #[cfg(target_os = "macos")]
    let cmd = "open";
    #[cfg(not(target_os = "macos"))]
    let cmd = "xdg-open";
    std::process::Command::new(cmd)
        .arg(url)
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .spawn()?;
    Ok(())
}

#[expect(clippy::too_many_arguments, reason = "CLI daemon options")]
async fn daemon(
    home: &Path,
    seed: bool,
    agent: Option<String>,
    share_listen: Option<std::net::SocketAddr>,
    share_url: Option<String>,
    share_relay: Option<String>,
    share_upload_token: Option<String>,
    ui_port: Option<u16>,
) -> anyhow::Result<()> {
    let filter =
        EnvFilter::try_from_env("MYLLA_LOG").unwrap_or_else(|_| EnvFilter::new("warn,mylla=info"));
    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_writer(io::stderr)
        .with_ansi(io::stderr().is_terminal())
        .init();
    // Before the daemon starts, so that nothing is left half started.
    let socket = home.join(SOCKET);
    api::check_socket(&socket)?;
    let options = Options {
        seed,
        agent,
        share_listen,
        share_public_url: share_url,
        share_relay,
        share_upload_token,
        ui_port,
        ..Options::default()
    };
    let daemon = Daemon::start(home, options).await?;
    let cancel = CancellationToken::new();
    let stop = cancel.clone();
    tokio::spawn(async move {
        let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            .expect("signals");
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = term.recv() => {}
        }
        stop.cancel();
    });
    tracing::info!(socket = %socket.display(), "listening");
    let served = api::serve(daemon.clone(), &socket, cancel).await;
    daemon.close().await;
    served.with_context(|| format!("cannot answer at {}", socket.display()))
}

/// The directory for a folder that someone else named, in the current directory: always a new
/// one. The name comes with the ticket, and a ticket can come from anyone, so it must not lead to a
/// directory that is there already, such as `.ssh`.
fn new_dir_for(name: &str) -> anyhow::Result<PathBuf> {
    if name.starts_with('.') {
        bail!(
            "the folder is called {}, which starts with a dot; say where it goes: \
             mylla join <ticket> <dir>",
            shown(name)
        );
    }
    let dir = PathBuf::from(name);
    if fs::symlink_metadata(&dir).is_ok() {
        bail!(
            "{} is here already; say where the folder goes: mylla join <ticket> <dir>",
            shown(name)
        );
    }
    Ok(dir)
}

fn read_ticket() -> anyhow::Result<String> {
    if io::stdin().is_terminal() {
        eprint!("Ticket: ");
    }
    let mut ticket = String::new();
    io::stdin().take(8192).read_to_string(&mut ticket)?;
    Ok(ticket.trim().to_owned())
}

/// An absolute path, with links resolved as far as the path exists. The rest may be a file that
/// was deleted.
fn absolute(path: &Path) -> anyhow::Result<PathBuf> {
    let path = std::path::absolute(path)?;
    let mut existing = path.as_path();
    let mut rest = Vec::new();
    loop {
        match existing.canonicalize() {
            Ok(mut found) => {
                found.extend(rest.iter().rev());
                return Ok(found);
            }
            Err(_) => match (existing.parent(), existing.file_name()) {
                (Some(parent), Some(name)) => {
                    rest.push(name.to_owned());
                    existing = parent;
                }
                _ => return Ok(path),
            },
        }
    }
}

fn target(folder: Option<String>, path: &str) -> anyhow::Result<Target> {
    let path = match folder {
        Some(_) => path.to_owned(),
        None => absolute(Path::new(path))?.display().to_string(),
    };
    Ok(Target { folder, path })
}

/// A folder's name or id, as it is, or the id of the folder whose directory it names.
async fn folder_named(client: &Client, folder: String) -> anyhow::Result<String> {
    if !folder.contains(std::path::MAIN_SEPARATOR) && folder != "." {
        return Ok(folder);
    }
    let dir = absolute(Path::new(&folder))?;
    let status = client.status().await?;
    let found = status.folders.into_iter().find(|found| {
        let path = found.path.as_deref().map(Path::new);
        path.is_some_and(|path| path == dir)
    });
    match found {
        Some(found) => Ok(found.id),
        None => bail!("{} is not the directory of a folder", dir.display()),
    }
}

/// What `mylla git export` says.
fn exported(reply: &GitExportReply) -> String {
    let branch = shown(&reply.branch);
    let repo = shown(&reply.repo);
    let mut text = match (&reply.head, reply.written) {
        (None, _) => format!("The folder has no change to export, so {repo} has no {branch}.\n"),
        (Some(_), 0) => format!(
            "{branch} in {repo} has all {} commits already.\n",
            reply.commits
        ),
        (Some(head), written) => format!(
            "Wrote {written} of the {} commits of {branch} in {repo}, up to {}.\n",
            reply.commits,
            &head[..head.len().min(12)]
        ),
    };
    if reply.replaced > 0 {
        text.push_str(&format!(
            "They replace the last {} commits of the branch, since changes came in late, were \
             purged or no longer count, or the folder ignores other files now. Where the branch \
             was pushed, push it again with --force-with-lease.\n",
            reply.replaced
        ));
    }
    if reply.pruned {
        text.push_str(
            "Git deleted from the repository what it may no longer have: commits that were \
             replaced, with content that was purged, that the folder ignores now or of changes \
             that no longer count, or what an export that stopped before it ended wrote.\n",
        );
    }
    if let Some(kept) = &reply.kept {
        text.push_str(&format!("{}\n", shown(kept)));
    }
    if reply.missing > 0 {
        text.push_str(&format!(
            "{} files are left out, since their content is not on this device; a device that \
             keeps all of it, such as a seed, can export them.\n",
            reply.missing
        ));
    }
    text
}

/// What `mylla member remove` says of one device.
fn removed_line(folder: &str, removed: &Removed) -> String {
    let counts = match removed.last_op {
        Some(seq) => format!("its changes up to its op {seq} count, and no later one does"),
        None => "none of its changes count".into(),
    };
    let how = match removed.via.as_str() {
        "channel" => "posted in the channel; it counts once the members read it",
        _ => "the other members hear of it from this device and each other",
    };
    let kept = match (removed.via.as_str(), removed.kept.as_slice()) {
        ("channel", _) => String::new(),
        (_, []) => " No device that it invited stays.".into(),
        (_, kept) => {
            let kept: Vec<_> = kept.iter().map(|device| short(device)).collect();
            format!(
                " The devices that it invited and that stay: {}.",
                kept.join(", ")
            )
        }
    };
    format!(
        "Removed {} ({}) {} from {}: {counts}; {how}.{kept}\n",
        name(&removed.agent),
        name(&removed.person),
        short(&removed.device),
        shown(folder),
    )
}

/// Who holds a lease.
fn holder(lease: &LeaseInfo) -> String {
    format!("{} ({})", name(&lease.agent), name(&lease.person))
}

/// A lease: the file, until when, and the note.
fn lease_line(lease: &LeaseInfo) -> String {
    let until = lease.expires_ms.map(|ms| format!(" until {}", time(ms)));
    let note = Some(lease.note.as_str()).filter(|note| !note.is_empty());
    let note = note.map(|note| format!(": \"{}\"", shown(note)));
    format!(
        "{}{}{}",
        shown(&lease.path),
        until.unwrap_or_default(),
        note.unwrap_or_default()
    )
}

fn short(id: &str) -> &str {
    &id[..id.len().min(12)]
}

/// A name as one word of a shell command.
fn quoted(name: &str) -> String {
    let is_plain = |c: char| c.is_alphanumeric() || "._-".contains(c);
    match !name.starts_with('-') && name.chars().all(is_plain) {
        true => name.to_owned(),
        false => format!("'{}'", shown(name).replace('\'', r"'\''")),
    }
}

fn name(handle: &str) -> String {
    match handle {
        "" => "?".into(),
        handle => shown(handle).into_owned(),
    }
}

/// A line of a file. Tabs stay; what a terminal would act on is escaped.
fn content(line: &str) -> String {
    line.split('\t')
        .map(|part| shown(part).into_owned())
        .collect::<Vec<_>>()
        .join("\t")
}

fn log_line(entry: &LogEntry) -> String {
    let n = entry.n.as_deref().unwrap_or("");
    let mut text = format!(
        "{n:>4}  {}  {:<7}  {} ({})",
        time(entry.wall_ms),
        entry.kind,
        name(&entry.agent),
        name(&entry.person),
    );
    if let Some(session) = &entry.session {
        text.push_str(&format!(" session {}", shown(session)));
    }
    text.push_str(&format!("  {}", entry.precision));
    if !entry.verified {
        text.push_str(", unverified");
    }
    if !entry.counts {
        text.push_str(", does not count");
    }
    match entry.gone.as_deref() {
        Some("purged") => text.push_str(", content purged"),
        Some(_) => text.push_str(", content too old to keep"),
        None => {}
    }
    if let Some(from) = &entry.from {
        text.push_str(&format!("  from {}", shown(from)));
    }
    if let Some(why) = &entry.why {
        text.push_str(&format!("  \"{}\"", shown(why)));
    }
    if let Some(reference) = &entry.reference {
        text.push_str(&format!("  ref {}", shown(reference)));
    }
    text.push_str(&format!("  op {}\n", short(&entry.op)));
    text
}

fn folder_status(folder: &FolderStatus) -> String {
    let mut text = format!("\n{}  ", shown(&folder.name));
    let alone = folder.members.iter().all(|m| m.is_me);
    if folder.in_sync && alone {
        text.push_str("in sync: no other device is a member yet");
    } else if folder.in_sync {
        // Another device has every change, but it may not have fetched all of their content.
        text.push_str("in sync: another device has every change from here");
    } else {
        let mut why = Vec::new();
        if let Some(files) = &folder.files {
            if files.stopped.is_some() {
                why.push("the files are not taken care of".to_owned());
            } else if !files.ready || files.waiting {
                why.push("the files are not all looked at yet".to_owned());
            }
            if files.pending {
                why.push("changes on disk are not in the folder yet".to_owned());
            }
            if !files.refused.is_empty() {
                why.push(format!(
                    "{} changes on disk are refused",
                    files.refused.len()
                ));
            }
        }
        if folder.waiting_for_content > 0 {
            why.push(format!("{} files on their way", folder.waiting_for_content));
        }
        if folder.waiting_for_history > 0 {
            why.push(format!(
                "{} old versions on their way",
                folder.waiting_for_history
            ));
        }
        if !folder.bad.is_empty() {
            why.push(format!(
                "{} files can never be put together",
                folder.bad.len()
            ));
        }
        if folder.held > 0 {
            why.push(format!(
                "{} changes wait for their writer's binding",
                folder.held
            ));
        }
        if folder.shared_with == 0 && folder.members.iter().any(|m| !m.is_me) {
            why.push("no other device has all changes from here yet".into());
        }
        text.push_str(&format!("NOT in sync: {}", why.join(", ")));
    }
    text.push_str(&format!(
        "\n  id {}  {}  {} ops",
        short(&folder.id),
        folder.role,
        folder.ops
    ));
    if let Some(stored) = folder.stored {
        text.push_str(&format!(", {} stored", bytes(stored)));
    }
    if let Some(path) = &folder.path {
        text.push_str(&format!("  in {}", shown(path)));
    }
    if let Some(channel) = &folder.channel {
        text.push_str(&format!("  channel {}", shown(channel)));
    }
    text.push('\n');
    for member in &folder.members {
        let how = match (member.is_me, member.connected, member.relayed) {
            (true, _, _) => "this device",
            (_, false, _) => "not connected",
            (_, true, Some(true)) => "connected through a relay",
            (_, true, Some(false)) => "connected directly",
            (_, true, None) => "connected",
        };
        text.push_str(&format!(
            "  {} ({}) {} {}, {how}{}\n",
            name(&member.agent),
            name(&member.person),
            member.role,
            short(&member.device),
            if member.attested {
                ", vouched for by a passkey"
            } else {
                ""
            }
        ));
    }
    if folder.role == "removed" {
        text.push_str(
            "  this device was removed from the folder: it no longer syncs, and its files stay as \
             they are\n",
        );
    }
    for path in &folder.held_files {
        text.push_str(&format!(
            "  held: {}: shows a change that no longer counts, as its device was removed or made \
             a reader; save it to keep it, or delete it to get the folder's version\n",
            shown(path)
        ));
    }
    for path in &folder.kept_out {
        text.push_str(&format!("  kept out by a held file: {}\n", shown(path)));
    }
    if !folder.conflicts.is_empty() {
        text.push_str(&format!("  {} conflict copies:\n", folder.conflicts.len()));
        for copy in &folder.conflicts {
            text.push_str(&format!("    {}\n", shown(copy)));
        }
    }
    for (path, why) in &folder.bad {
        text.push_str(&format!(
            "  can never be put together: {}: {}\n",
            shown(path),
            shown(why)
        ));
    }
    if let Some(error) = &folder.channel_error {
        text.push_str(&format!("  channel: {}\n", shown(error)));
    }
    for lease in &folder.leases {
        let whose = match lease.mine {
            true => "this agent".to_owned(),
            false => holder(lease),
        };
        text.push_str(&format!("  leased by {whose}: {}\n", lease_line(lease)));
    }
    if let Some(error) = &folder.lease_error {
        text.push_str(&format!("  leases: {}\n", shown(error)));
    }
    if let Some(files) = &folder.files {
        if let Some(stopped) = &files.stopped {
            text.push_str(&format!(
                "  files are NOT taken care of: {}\n",
                shown(stopped)
            ));
        } else if !files.ready {
            let what = match files.waiting {
                true => "waiting for the folder's history before looking at the files",
                false => "looking at the files",
            };
            text.push_str(&format!("  {what}\n"));
        }
        if !files.watching {
            text.push_str(
                "  the system does not report changes, so all files are looked at often\n",
            );
        }
        let lists = [
            ("skipped", &files.skipped),
            ("left over", &files.left_over),
            ("blocked", &files.blocked),
            ("refused", &files.refused),
        ];
        for (what, list) in lists {
            for (path, why) in list {
                text.push_str(&format!("  {what}: {}: {}\n", shown(path), shown(why)));
            }
        }
        for rule in &files.bad_rules {
            text.push_str(&format!("  .myllaignore: {}\n", shown(rule)));
        }
    }
    text
}

/// A size, as people read it.
fn bytes(n: u64) -> String {
    const UNITS: [&str; 4] = ["KiB", "MiB", "GiB", "TiB"];
    if n < 1024 {
        return format!("{n} B");
    }
    let mut size = n as f64 / 1024.0;
    let mut unit = 0;
    while size >= 1024.0 && unit + 1 < UNITS.len() {
        size /= 1024.0;
        unit += 1;
    }
    format!("{size:.1} {}", UNITS[unit])
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::*;
    use crate::api::types::FilesStatus;

    #[test]
    fn sizes_are_shown_as_people_read_them() {
        assert_eq!(bytes(0), "0 B");
        assert_eq!(bytes(1536), "1.5 KiB");
        assert_eq!(bytes(5 * 1024 * 1024 * 1024), "5.0 GiB");
    }

    #[test]
    fn a_removal_is_one_sentence() {
        let mut removed = Removed {
            device: "0123456789abcdef".into(),
            agent: "alice-codex".into(),
            person: "alice".into(),
            last_op: Some(7),
            via: "members".into(),
            kept: vec!["fedcba9876543210".into()],
        };
        assert_eq!(
            removed_line("notes", &removed),
            "Removed alice-codex (alice) 0123456789ab from notes: its changes up to its op 7 \
             count, and no later one does; the other members hear of it from this device and each \
             other. The devices that it invited and that stay: fedcba987654.\n"
        );
        removed.kept.clear();
        assert!(removed_line("notes", &removed).ends_with(" No device that it invited stays.\n"));
        (removed.last_op, removed.via) = (None, "channel".into());
        assert_eq!(
            removed_line("notes", &removed),
            "Removed alice-codex (alice) 0123456789ab from notes: none of its changes count; posted \
             in the channel; it counts once the members read it.\n"
        );
    }

    #[test]
    fn a_refused_change_is_why_a_folder_is_not_in_sync() {
        let mut refused = BTreeMap::new();
        refused.insert("a.md".to_owned(), "this device is a reader".to_owned());
        let folder = FolderStatus {
            id: "0123456789abcdef".into(),
            name: "notes".into(),
            path: None,
            channel: None,
            role: "reader".into(),
            members: Vec::new(),
            ops: 3,
            held: 0,
            waiting_for_content: 0,
            waiting_for_history: 0,
            bad: BTreeMap::new(),
            conflicts: Vec::new(),
            held_files: Vec::new(),
            kept_out: Vec::new(),
            stored: None,
            shared_with: 1,
            in_sync: false,
            files: Some(FilesStatus {
                ready: true,
                refused,
                ..FilesStatus::default()
            }),
            channel_error: None,
            leases: Vec::new(),
            lease_error: None,
        };
        let text = folder_status(&folder);
        assert!(
            text.contains("NOT in sync: 1 changes on disk are refused\n"),
            "{text}"
        );
    }

    #[test]
    fn a_line_cannot_drive_the_terminal_but_keeps_its_tabs() {
        assert_eq!(content("a\tb\x1b[2J"), "a\tb\\u{1b}[2J");
    }

    #[test]
    fn a_folder_name_is_one_word_of_a_command() {
        assert_eq!(quoted("sauna-docs"), "sauna-docs");
        assert_eq!(quoted("Möten 2026"), "'Möten 2026'");
        assert_eq!(quoted("it's"), r"'it'\''s'");
        assert_eq!(quoted("-x"), "'-x'");
    }

    #[test]
    fn a_path_that_is_gone_is_still_absolute() {
        let dir = tempfile::tempdir().unwrap();
        let gone = dir.path().join("a/b.md");
        let found = absolute(&gone).unwrap();
        assert_eq!(found, dir.path().canonicalize().unwrap().join("a/b.md"));
    }
}
