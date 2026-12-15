use celld_logic::log_tier::fleet_capture_txids;

#[test]
fn repeated_fleet_failures_do_not_replay_the_bucket_prefix() {
    // The failed pipeline never advanced the fleet proof. Each minute
    // three more writes arrive, then fallback uploads them to the bucket.
    let mut durable = 7653;
    let mut captured = Vec::new();
    for _ in 0..60 {
        let position = durable + 3;
        captured.extend(fleet_capture_txids(0, durable, position));
        durable = position;
    }
    assert_eq!(captured, (7654..=7833).collect::<Vec<_>>());
}

#[test]
fn pipeline_reset_retries_every_unproved_transaction() {
    // Before reset, an earlier ordered round owns 11..=15. After reset
    // only 11 and 12 have reached the bucket; 13..=15 must be recaptured.
    assert!(fleet_capture_txids(15, 10, 17).eq(16..=17));
    assert!(fleet_capture_txids(10, 12, 17).eq(13..=17));
    assert!(fleet_capture_txids(10, 17, 17).next().is_none());
}
