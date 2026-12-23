//! The pulicat replicas of the `groups` table: real servers on hosts of their own, over stores of
//! their own, started as the pulicat simulation starts the replicas of the `cluster` table.
use crate::rng::derive;
use pulicat_server::run::{Connections, serve_with};
use pulicat_server_sim::World;
use pulicat_server_sim::harness::{ADMIN_PORT, CLIENT_PORT, Harness};
use pulicat_server_sim::net::{Closing, incoming};
use std::collections::BTreeSet;
use std::net::{IpAddr, Ipv4Addr};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;
use turmoil::net::TcpListener;

/// The replicas of the `groups` table, which hold what the simulation replays at the end.
#[derive(Debug)]
pub struct GroupReplicas {
    /// The stores the replicas share.
    pub world: World,
    pub hosts: Vec<&'static str>,
    closings: Vec<Arc<Closing>>,
    down: BTreeSet<usize>,
}

impl GroupReplicas {
    /// Starts a server on each of `hosts`, which start again with new replica ids when their host
    /// is bounced.
    pub fn start(harness: &mut Harness<'_>, seed: u64, hosts: Vec<&'static str>) -> Self {
        let world = World::new(derive(seed, 0x6772_6f75));
        let mut closings = Vec::new();
        for (index, name) in hosts.iter().enumerate() {
            let host = index as u64;
            let world = world.clone();
            let starts = Arc::new(AtomicU64::new(0));
            let closing = Arc::new(Closing::default());
            closings.push(Arc::clone(&closing));
            harness.sim_host(name, move || {
                let world = world.clone();
                let closing = Arc::clone(&closing);
                let incarnation = starts.fetch_add(1, Ordering::SeqCst);
                async move {
                    closing.finish();
                    let any = IpAddr::from(Ipv4Addr::UNSPECIFIED);
                    let client = Arc::new(TcpListener::bind((any, CLIENT_PORT)).await?);
                    let admin = Arc::new(TcpListener::bind((any, ADMIN_PORT)).await?);
                    // A server that cannot start exits; it is started again here.
                    loop {
                        let connections = Connections {
                            client: incoming(Arc::clone(&client), Arc::clone(&closing)),
                            admin: incoming(Arc::clone(&admin), Arc::clone(&closing)),
                        };
                        let env = world.env(host, incarnation);
                        if let Ok(running) = serve_with(env, connections, world.config()).await {
                            std::future::pending::<()>().await;
                            drop(running);
                        } else {
                            tokio::time::sleep(Duration::from_millis(200)).await;
                        }
                    }
                }
            });
        }
        Self {
            world,
            hosts,
            closings,
            down: BTreeSet::new(),
        }
    }

    /// Stops replica `index` and leaves it down. Whether it was up.
    pub fn crash(&mut self, harness: &mut Harness<'_>, index: usize) -> bool {
        let Some(host) = self.hosts.get(index) else {
            return false;
        };
        let up = self.down.insert(index);
        if up {
            self.closings[index].begin();
            harness.sim_crash(host);
        }
        up
    }

    /// Starts replica `index` again, if it is down.
    pub fn restart(&mut self, harness: &mut Harness<'_>, index: usize) {
        if self.down.remove(&index) {
            self.closings[index].begin();
            harness.sim_bounce(self.hosts[index]);
        }
    }

    /// Starts every replica that is down.
    pub fn restart_all(&mut self, harness: &mut Harness<'_>) {
        for index in self.down.clone() {
            self.restart(harness, index);
        }
    }
}
