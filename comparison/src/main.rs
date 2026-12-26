//! Measures other libraries as `examples/bench` measures `shm-transport`: an echo between two processes.
//!
//! ```text
//! comparison [RUNS [NAME...]]    starts each server itself, one at a time, and measures it
//! ```
//!
//! The variables of `examples/bench` for sizes and processors work here too, but there is one client.

#[path = "../../examples/bench/harness.rs"]
#[allow(dead_code)]
mod harness;
#[path = "../../examples/bench/shared.rs"]
mod shared;

mod aeron;
mod grpc;
mod iceoryx;

use harness::{Connect, Result, Servers, measure, pin, print_header};
use shm_transport::DEFAULT_SPIN;
use std::process::Command;
use std::time::Duration;

struct Library {
    name: &'static str,
    serve: fn(&str) -> Result<()>,
    connect: Connect,
}

const LIBRARIES: [Library; 5] = [
    Library {
        name: "ours",
        serve: |path| shared::serve(path, DEFAULT_SPIN, Duration::ZERO),
        connect: |path| shared::connect(path, DEFAULT_SPIN),
    },
    Library { name: "iceoryx2", serve: iceoryx::serve, connect: iceoryx::connect },
    Library { name: "aeron", serve: aeron::serve, connect: aeron::connect },
    Library { name: "grpc", serve: grpc::serve, connect: grpc::connect },
    Library { name: "grpc-stream", serve: grpc::serve, connect: grpc::connect_two_way },
];

fn main() -> Result<()> {
    let arguments: Vec<String> = std::env::args().skip(1).collect();
    if let [command, name, address] = arguments.as_slice()
        && command == "serve"
    {
        let library = LIBRARIES.iter().find(|library| library.name == name).ok_or("unknown library")?;
        pin("BENCH_SERVER_CORE", 0);
        return (library.serve)(address);
    }
    let runs: usize = arguments.first().map_or(Ok(1), |runs| runs.parse())?;
    // Aeron keeps its files in the address's folder, and memory is where it wants them.
    let folder = format!("/dev/shm/comparison-{}", std::process::id());
    std::fs::create_dir(&folder)?;
    let names = arguments.get(1..).unwrap_or_default();
    let is_chosen = |name: &str| names.is_empty() || names.iter().any(|chosen| chosen == name);
    print_header();
    for run in 0..runs {
        for library in LIBRARIES.iter().filter(|library| is_chosen(library.name)) {
            let address = format!("{folder}/{}-{run}", library.name);
            let server =
                Command::new(std::env::current_exe()?).args(["serve", library.name, &address]).spawn()?;
            let _server = Servers(vec![server]);
            measure(library.connect, library.name, &address)?;
        }
    }
    std::fs::remove_dir_all(folder)?;
    Ok(())
}
