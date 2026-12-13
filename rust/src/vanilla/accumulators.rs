//! Per-group accumulators shared by the strategies.

use std::collections::HashMap;

use crate::common::{DataPoints, VanillaGroupResult};

pub type GroupKey = (i32, i32);

/// Running sums for single-pass mean/max/variance (E[E^2] - E[E]^2).
#[derive(Clone, Copy, Debug)]
pub struct Sums {
    pub count: u64,
    pub sum_c: f64,
    pub max_d: f64,
    pub sum_e: f64,
    pub sum_e2: f64,
}

impl Default for Sums {
    fn default() -> Self {
        Sums {
            count: 0,
            sum_c: 0.0,
            max_d: f64::NEG_INFINITY,
            sum_e: 0.0,
            sum_e2: 0.0,
        }
    }
}

impl Sums {
    #[inline(always)]
    pub fn add(&mut self, data: &DataPoints, i: usize) {
        let e = data.e[i];
        self.count += 1;
        self.sum_c += data.c[i];
        if data.d[i] > self.max_d {
            self.max_d = data.d[i];
        }
        self.sum_e += e;
        self.sum_e2 += e * e;
    }

    pub fn merge(&mut self, other: &Sums) {
        self.count += other.count;
        self.sum_c += other.sum_c;
        if other.max_d > self.max_d {
            self.max_d = other.max_d;
        }
        self.sum_e += other.sum_e;
        self.sum_e2 += other.sum_e2;
    }

    pub fn to_result(self, key: GroupKey) -> VanillaGroupResult {
        let n = self.count as f64;
        let mean_e = self.sum_e / n;
        let var = self.sum_e2 / n - mean_e * mean_e;
        VanillaGroupResult {
            grp: key.0,
            subgrp: key.1,
            mean_of_c: self.sum_c / n,
            max_of_d: self.max_d,
            var_of_e: var,
            var_of_e2: var,
        }
    }
}

pub fn results_from_sums(groups: &HashMap<GroupKey, Sums>) -> Vec<VanillaGroupResult> {
    groups.iter().map(|(key, sums)| sums.to_result(*key)).collect()
}
