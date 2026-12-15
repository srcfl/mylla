//! The `mylla` command: the daemon and the commands that talk to it.

fn main() -> std::process::ExitCode {
    mylla::cli::main()
}
