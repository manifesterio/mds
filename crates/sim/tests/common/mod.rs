/// Seeds per sweep: the `SIM_SEEDS` environment variable, or 1000.
pub fn seed_count() -> u64 {
    std::env::var("SIM_SEEDS")
        .ok()
        .and_then(|s| s.trim().parse().ok())
        .unwrap_or(1000)
}
