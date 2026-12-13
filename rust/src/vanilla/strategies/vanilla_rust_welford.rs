//! One pass with Welford's running mean and sum of squared deviations.

use std::collections::HashMap;

use crate::common::{DataPoints, VanillaGroupResult};
use crate::vanilla::accumulators::GroupKey;

struct Welford {
    count: u64,
    sum_c: f64,
    max_d: f64,
    mean_e: f64,
    m2_e: f64,
}

impl Default for Welford {
    fn default() -> Self {
        Welford {
            count: 0,
            sum_c: 0.0,
            max_d: f64::NEG_INFINITY,
            mean_e: 0.0,
            m2_e: 0.0,
        }
    }
}

pub fn vanilla_rust_welford(data: &DataPoints, _threads: usize) -> Vec<VanillaGroupResult> {
    let mut groups: HashMap<GroupKey, Welford> = HashMap::new();
    for i in 0..data.len() {
        let w = groups.entry((data.grp[i], data.subgrp[i])).or_default();
        w.count += 1;
        w.sum_c += data.c[i];
        if data.d[i] > w.max_d {
            w.max_d = data.d[i];
        }
        let delta = data.e[i] - w.mean_e;
        w.mean_e += delta / w.count as f64;
        w.m2_e += delta * (data.e[i] - w.mean_e);
    }
    groups
        .into_iter()
        .map(|((grp, subgrp), w)| {
            let n = w.count as f64;
            let var = w.m2_e / n;
            VanillaGroupResult {
                grp,
                subgrp,
                mean_of_c: w.sum_c / n,
                max_of_d: w.max_d,
                var_of_e: var,
                var_of_e2: var,
            }
        })
        .collect()
}
