use std::{env, io, process};
use strata_journal::{Mutation, Store};

fn main() {
    if let Err(error) = run() {
        eprintln!("strata: {error}");
        process::exit(1);
    }
}
fn run() -> io::Result<()> {
    let args: Vec<_> = env::args().collect();
    if args.len() < 3 {
        return Err(io::Error::new(io::ErrorKind::InvalidInput, "usage: strata DIR put KEY VALUE | get KEY | delete KEY | scan PREFIX | compact | stats"));
    }
    let mut store = Store::open(&args[1])?;
    match args[2].as_str() {
        "put" if args.len() == 5 => println!(
            "committed {}",
            store.write_batch(vec![Mutation::Put(
                args[3].as_bytes().to_vec(),
                args[4].as_bytes().to_vec()
            )])?
        ),
        "delete" if args.len() == 4 => println!(
            "committed {}",
            store.write_batch(vec![Mutation::Delete(args[3].as_bytes().to_vec())])?
        ),
        "get" if args.len() == 4 => match store.get(args[3].as_bytes())? {
            Some(value) => println!("{}", String::from_utf8_lossy(value)),
            None => {
                println!("(missing)");
                process::exit(3);
            }
        },
        "scan" if args.len() == 4 => {
            for (key, value) in store.scan_prefix(args[3].as_bytes(), 100)? {
                println!(
                    "{:?}\t{:?}",
                    String::from_utf8_lossy(key),
                    String::from_utf8_lossy(value)
                );
            }
        }
        "compact" if args.len() == 3 => {
            store.compact()?;
            println!("compacted");
        }
        "stats" if args.len() == 3 => println!("{:?}", store.stats()?),
        _ => {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid command or argument count",
            ))
        }
    }
    Ok(())
}
