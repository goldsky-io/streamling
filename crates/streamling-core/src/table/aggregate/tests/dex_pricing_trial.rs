//! On the paired plugin branch the DEX pricing engine sends one complete block
//! of observations and uses the computed prices when valuing the next block.
use super::*;
use std::io::{BufRead, BufReader, Write};
use std::os::unix::net::{UnixListener, UnixStream};
use std::time::Instant;

const SQL: &str = "SELECT address, sum(amount.price * amount.weight) / sum(amount.weight) AS price, sum(amount.weight) AS weight, count(*) AS n FROM transfers GROUP BY address";

async fn serve(peer: UnixStream) {
    use arrow::array::StructArray;
    let fields = arrow::datatypes::Fields::from(vec![
        Field::new("price", DataType::Float64, false),
        Field::new("weight", DataType::Float64, false),
    ]);
    let f = Fixture::new(
        Field::new("amount", DataType::Struct(fields.clone()), false),
        None,
    )
    .await;
    f.register(SQL).await.unwrap();
    f.base.start().await.unwrap();
    let table = f.session_manager.tables().get(AGGREGATE).unwrap();
    let mut peer = BufReader::new(peer);
    peer.get_mut().write_all(b"ready\n").unwrap();
    let mut line = String::new();
    let mut sequence = 0;
    let mut apply = Duration::ZERO;
    let mut lookup = Duration::ZERO;
    let mut next_id = 0i64;
    while peer.read_line(&mut line).unwrap() != 0 {
        let observations: Vec<(String, u64, u64)> = serde_json::from_str(&line).unwrap();
        line.clear();
        let keys: Vec<_> = observations
            .iter()
            .map(|(token, _, _)| format!("{sequence}:{token}"))
            .collect();
        let amounts = StructArray::new(
            fields.clone(),
            vec![
                Arc::new(Float64Array::from_iter_values(
                    observations.iter().map(|o| f64::from_bits(o.1)),
                )),
                Arc::new(Float64Array::from_iter_values(
                    observations.iter().map(|o| f64::from_bits(o.2)),
                )),
            ],
            None,
        );
        let rows: Vec<_> = keys
            .iter()
            .map(|key| {
                next_id += 1;
                (next_id, Some(key.as_str()), None, "i")
            })
            .collect();
        let start = Instant::now();
        f.apply_columns(&rows, Arc::new(amounts), &[]).await;
        apply += start.elapsed();
        let start = Instant::now();
        let groups: BTreeMap<_, _> = observations
            .iter()
            .zip(&keys)
            .map(|(row, key)| (&row.0, key.as_str()))
            .collect();
        let keys = StringArray::from_iter_values(groups.values().copied());
        let results = table.lookup_rows(&[Arc::new(keys)], None).unwrap();
        let price = results.column(1).as_primitive::<Float64Type>();
        let weight = results.column(2).as_primitive::<Float64Type>();
        let count = results.column(3).as_primitive::<Int64Type>();
        let result: Vec<_> = groups
            .keys()
            .enumerate()
            .filter(|(i, _)| weight.value(*i) > 0.0)
            .map(|(i, token)| {
                assert!(results.is_valid(i));
                (
                    token,
                    price.value(i).to_bits(),
                    weight.value(i).to_bits(),
                    count.value(i),
                )
            })
            .collect();
        lookup += start.elapsed();
        let mut reply = serde_json::to_vec(&result).unwrap();
        reply.push(b'\n');
        peer.get_mut().write_all(&reply).unwrap();
        sequence += 1;
    }
    eprintln!(
        "observations={next_id} blocks_with_observations={sequence} apply_ms={:.2} lookup_ms={:.2}",
        apply.as_secs_f64() * 1000.,
        lookup.as_secs_f64() * 1000.
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "driven by the paired DEX plugin pricing trial"]
async fn dex_pricing_server() {
    let socket = std::env::var("DEX_AGG_SOCKET").unwrap();
    let server = UnixListener::bind(socket).unwrap();
    for _ in 0..5 {
        serve(server.accept().unwrap().0).await;
    }
}
