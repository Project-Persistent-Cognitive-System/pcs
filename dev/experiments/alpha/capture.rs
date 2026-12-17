//! Only RUSTC_WORKSPACE_WRAPPER receives these flags. Dependencies stay uninstrumented.
use std::{
    env,
    process::{Command, ExitCode},
};

fn main() -> ExitCode {
    let mut args = env::args_os().skip(1);
    let Some(compiler) = args.next() else {
        return ExitCode::FAILURE;
    };
    let status = Command::new(compiler)
        .args(args)
        .arg("-Cinstrument-coverage")
        .arg("-Clink-arg=/INCREMENTAL:NO")
        .status();
    if status.is_ok_and(|exit| exit.success()) {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    }
}
