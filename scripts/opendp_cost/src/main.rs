//! Time per noisy value: OpenDP 0.16, with two granularities, and GhostDump's
//! exact sampler. One million values per run, bounds [0, 100000], ε = 1, one
//! thread. Prints CSV; the argument is the number of runs (5 by default).

use std::hint::black_box;
use std::time::Instant;

use ghostdump::engine::laplace::discrete_laplace;
use opendp::domains::AtomDomain;
use opendp::measurements::make_laplace;
use opendp::measures::MaxDivergence;
use opendp::metrics::AbsoluteDistance;
use rand::{SeedableRng, rngs::StdRng};

const VALUES: usize = 1_000_000;
/// Width of the bounds over ε.
const SCALE: f64 = 100_000.0;

fn time(run: usize, name: &str, epsilon: f64, mut sample: impl FnMut()) {
    let start = Instant::now();
    for _ in 0..VALUES {
        sample();
    }
    let micros = start.elapsed().as_secs_f64() * 1e6 / VALUES as f64;
    println!("{run},{name},{epsilon},{micros:.4}");
}

fn main() {
    let runs: usize = std::env::args()
        .nth(1)
        .map_or(5, |n| n.parse().expect("runs"));
    println!("run,sampler,epsilon,microseconds_per_value");
    // The default granularity, and 2^-7, the power of two just under the
    // hundredths that GhostDump writes with `scale = 2`.
    let granularities = [("opendp_default", None), ("opendp_2^-7", Some(-7))];
    for run in 1..=runs {
        for (name, k) in granularities {
            let laplace = make_laplace::<_, _, MaxDivergence>(
                AtomDomain::<f64>::new_non_nan(),
                AbsoluteDistance::<f64>::default(),
                SCALE,
                k,
            )
            .expect("a valid mechanism");
            let epsilon = laplace.map(&SCALE).expect("a finite epsilon");
            time(run, name, epsilon, || {
                black_box(laplace.invoke(black_box(&45_000.0)).expect("a value"));
            });
        }
        // In hundredths, as `scale = 2` does.
        let mut rng = StdRng::seed_from_u64(run as u64);
        time(run, "ghostdump_exact", 1.0, || {
            black_box(discrete_laplace(black_box(SCALE as u64 * 100), &mut rng));
        });
    }
}
