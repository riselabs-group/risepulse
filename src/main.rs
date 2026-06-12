#[macro_use]
pub mod macros;

pub mod cli;
pub mod config;
pub mod metrics;
pub mod network;
pub mod scenarios;
pub mod utils;

use config::Config;
use utils::fs::load_payloads;

#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("{}", "=".repeat(85));
    println!("🛡️  RUST-V BENCHMARK SUITE INITIATED");
    println!("{}", "=".repeat(85));

    let config = Config::load_or_generate();

    loop {
        let choice = cli::show_menu();

        match choice.trim() {
            "1" => {
                let payloads = load_payloads(&config);
                if payloads.is_empty() {
                    return Ok(());
                }
                scenarios::scenario_1::run_scenario_1(config.clone(), payloads).await;
                break;
            }
            "2" => {
                let payloads = load_payloads(&config);
                if payloads.is_empty() {
                    return Ok(());
                }
                scenarios::scenario_2::run_scenario_2(config.clone(), payloads).await;
                break;
            }
            "3" => {
                cli::print_tutorial();
            }
            "0" => {
                println!("👋 Benchmark suite shutting down. Goodbye!");
                std::process::exit(0);
            }
            _ => println!("❌ Invalid selection. Please enter 0, 1, 2, or 3."),
        }
    }

    Ok(())
}
