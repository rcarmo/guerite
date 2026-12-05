use super::{Connections, Ordering};

#[test]
fn shutdown_closes_existing_and_late_accepted_connections() {
    let connections = Connections::default();
    let existing = connections.track();
    assert!(!existing.closed.load(Ordering::Acquire));

    connections.close_all();
    assert!(existing.closed.load(Ordering::Acquire));
    let late = connections.track();
    assert!(late.closed.load(Ordering::Acquire));
}
