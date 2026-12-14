use graph::parser::cypher::Parser;
use std::{hint::black_box, time::Instant};
fn main() {
    let path = std::env::args().nth(1).expect("input TSV");
    let input = std::fs::read_to_string(path).unwrap();
    for line in input.lines() {
        let (id, query) = line.split_once('\t').unwrap();
        Parser::new(query).parse().unwrap();
        for _ in 0..5000 {
            black_box(Parser::new(black_box(query)).parse().unwrap());
        }
        let n = 5000;
        for i in 0..5 {
            let start = Instant::now();
            for _ in 0..n {
                black_box(Parser::new(black_box(query)).parse().unwrap());
            }
            println!("{id}\t{i}\t{:.2}", start.elapsed().as_nanos() as f64 / n as f64);
        }
    }
}
