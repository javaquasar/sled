//! File-backed progress check. Run each policy in its own process under
//! an external deadline, so a blocked flush cannot strand the test runner.
use std::time::Instant;

fn body(mut seed: u64, size: usize) -> Vec<u8> {
    seed = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
    (0..size)
        .map(|_| {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            (seed >> 24) as u8
        })
        .collect()
}

fn run(every: u64) {
    let path = std::env::temp_dir().join(format!(
        "sled-progress-{}-{}",
        std::process::id(),
        every
    ));
    std::fs::create_dir(&path).unwrap();
    let result = exercise(&path, every);
    result.unwrap();
    std::fs::remove_dir_all(path).unwrap();
}

fn exercise(path: &std::path::Path, every: u64) -> sled::Result<()> {
    const ROWS: u64 = 4000;
    let key = |n: u64| format!("v0008row-{n:06}").into_bytes();
    let event =
        |n: u64, tail: &[u8]| [b"h0008", &n.to_be_bytes()[..], tail].concat();
    let db = sled::open(path)?;
    let start = Instant::now();
    for n in 0..ROWS {
        let mut batch = sled::Batch::default();
        batch.insert(&b"m0008"[..], body(n, 4000));
        batch.insert(key(n), body(n + 1, 4000));
        batch.insert(event(n, b""), body(n + 2, 200));
        batch.insert(event(n, b"v"), body(n + 3, 1024));
        if n >= 16 {
            batch.remove(event(n - 16, b""));
            batch.remove(event(n - 16, b"v"));
        }
        db.apply_batch(batch)?;
        if (n + 1) % every == 0 {
            db.flush()?;
        }
        if (n + 1) % 200 == 0 {
            eprintln!(
                "every={every} flushed={} elapsed_ms={}",
                n + 1,
                start.elapsed().as_millis()
            );
        }
    }
    drop(db);
    let db = sled::open(path)?;
    assert_eq!(db.len(), ROWS as usize + 33);
    assert_eq!(&db.get(b"m0008")?.unwrap()[..], body(ROWS - 1, 4000));
    for n in 0..ROWS {
        assert_eq!(&db.get(key(n))?.unwrap()[..], body(n + 1, 4000));
        if n >= ROWS - 16 {
            assert_eq!(&db.get(event(n, b""))?.unwrap()[..], body(n + 2, 200));
            assert_eq!(
                &db.get(event(n, b"v"))?.unwrap()[..],
                body(n + 3, 1024)
            );
        }
    }
    Ok(())
}

#[test]
#[ignore = "local I/O diagnostic"]
fn flush_each_write() {
    run(1);
}

#[test]
#[ignore = "local I/O diagnostic"]
fn flush_every_200() {
    run(200);
}
