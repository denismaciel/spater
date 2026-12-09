//! Which queue to try first on each dequeue.

use rand::RngExt;

#[derive(Debug, Clone)]
pub struct QueueOrder {
    weights: Vec<(String, u32)>,
    total_weight: u64,
    strict: Option<Vec<String>>,
}

impl QueueOrder {
    /// Weights are normalized by their GCD, as in asynq, so {a: 6, b: 3}
    /// behaves like {a: 2, b: 1}.
    pub fn new(queues: &[(String, u32)], strict_priority: bool) -> Self {
        let mut weights: Vec<(String, u32)> =
            queues.iter().filter(|(_, w)| *w > 0).cloned().collect();
        let g = weights.iter().fold(0, |acc, (_, w)| gcd(acc, *w)).max(1);
        for (_, w) in &mut weights {
            *w /= g;
        }
        let total_weight = weights.iter().map(|(_, w)| u64::from(*w)).sum();
        let strict = strict_priority.then(|| {
            let mut sorted = weights.clone();
            sorted.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
            sorted.into_iter().map(|(q, _)| q).collect()
        });
        Self {
            weights,
            total_weight,
            strict,
        }
    }

    pub fn names(&self) -> Vec<String> {
        self.weights.iter().map(|(q, _)| q.clone()).collect()
    }

    pub fn weights(&self) -> &[(String, u32)] {
        &self.weights
    }

    pub fn strict(&self) -> bool {
        self.strict.is_some()
    }

    /// Writes the queue order into `out` without allocating (for up to 64 queues).
    ///
    /// Strict: always highest priority first.
    /// Weighted: weighted sampling without replacement directly over the `k`
    /// queues (`O(k^2)` integer ops, independent of weight magnitude, identical
    /// distribution to expanding and shuffling).
    pub fn fill_order<'a>(&'a self, out: &mut Vec<&'a str>) {
        out.clear();
        let k = self.weights.len();
        if k == 0 {
            return;
        }
        if k == 1 {
            out.push(self.weights[0].0.as_str());
            return;
        }
        if let Some(sorted) = &self.strict {
            out.extend(sorted.iter().map(String::as_str));
            return;
        }
        let mut rng = rand::rng();
        let mut remaining = self.total_weight;
        if k <= 64 {
            let mut used = 0u64;
            for step in 0..k {
                if step + 1 == k {
                    for (i, (q, _)) in self.weights.iter().enumerate() {
                        if (used & (1u64 << i)) == 0 {
                            out.push(q.as_str());
                            break;
                        }
                    }
                    break;
                }
                let mut r = rng.random_range(0..remaining);
                for (i, (q, w)) in self.weights.iter().enumerate() {
                    if (used & (1u64 << i)) != 0 {
                        continue;
                    }
                    let w = u64::from(*w);
                    if r < w {
                        out.push(q.as_str());
                        used |= 1u64 << i;
                        remaining -= w;
                        break;
                    }
                    r -= w;
                }
            }
        } else {
            let mut used = vec![false; k];
            for step in 0..k {
                if step + 1 == k {
                    if let Some(i) = used.iter().position(|u| !*u) {
                        out.push(self.weights[i].0.as_str());
                    }
                    break;
                }
                let mut r = rng.random_range(0..remaining);
                for (i, (q, w)) in self.weights.iter().enumerate() {
                    if used[i] {
                        continue;
                    }
                    let w = u64::from(*w);
                    if r < w {
                        out.push(q.as_str());
                        used[i] = true;
                        remaining -= w;
                        break;
                    }
                    r -= w;
                }
            }
        }
    }

    /// Strict: always highest priority first. Weighted: each queue appears
    /// in order sampled without replacement proportional to its weight, so a
    /// queue with weight 6 is tried first ~6x as often as one with weight 1,
    /// but low-priority queues are never starved.
    pub fn order(&self) -> Vec<String> {
        if self.weights.len() <= 1 {
            return self.names();
        }
        if let Some(sorted) = &self.strict {
            return sorted.clone();
        }
        let mut refs = Vec::with_capacity(self.weights.len());
        self.fill_order(&mut refs);
        refs.into_iter().map(str::to_string).collect()
    }
}

fn gcd(a: u32, b: u32) -> u32 {
    if b == 0 {
        a
    } else {
        gcd(b, a % b)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn qs(v: &[(&str, u32)]) -> Vec<(String, u32)> {
        v.iter().map(|(q, w)| (q.to_string(), *w)).collect()
    }

    #[test]
    fn strict_sorts_by_priority() {
        let o = QueueOrder::new(&qs(&[("low", 1), ("critical", 6), ("default", 3)]), true);
        assert_eq!(o.order(), vec!["critical", "default", "low"]);
        let mut buf = Vec::new();
        o.fill_order(&mut buf);
        assert_eq!(buf, vec!["critical", "default", "low"]);
    }

    #[test]
    fn weighted_normalizes_and_roughly_respects_weights() {
        let o = QueueOrder::new(&qs(&[("a", 6), ("b", 3)]), false);
        assert_eq!(o.weights(), &qs(&[("a", 2), ("b", 1)])[..]);
        let firsts = (0..3000).filter(|_| o.order()[0] == "a").count();
        assert!(
            (1800..2200).contains(&firsts),
            "a first {firsts}/3000 times"
        );
        assert_eq!(o.order().len(), 2);
    }

    #[test]
    fn weighted_large_weights_without_expansion() {
        let o = QueueOrder::new(&qs(&[("heavy", 1000), ("light", 1)]), false);
        assert_eq!(o.weights(), &qs(&[("heavy", 1000), ("light", 1)])[..]);
        let mut buf = Vec::with_capacity(2);
        let mut heavy_first = 0usize;
        let trials = 20_000;
        for _ in 0..trials {
            o.fill_order(&mut buf);
            assert_eq!(buf.len(), 2);
            assert_ne!(buf[0], buf[1]);
            if buf[0] == "heavy" {
                heavy_first += 1;
            }
        }
        // Expected light_first ~ 20 +/- ~15; heavy_first should be overwhelmingly > 99%.
        assert!(
            heavy_first > 19_900 && heavy_first < 20_000,
            "heavy_first={heavy_first}/{trials}"
        );
    }

    #[test]
    fn weighted_many_queues_over_64() {
        let queues: Vec<(String, u32)> = (0..70).map(|i| (format!("q{i}"), i + 1)).collect();
        let o = QueueOrder::new(&queues, false);
        let mut buf = Vec::with_capacity(70);
        o.fill_order(&mut buf);
        assert_eq!(buf.len(), 70);
        let mut sorted = buf.clone();
        sorted.sort_unstable();
        sorted.dedup();
        assert_eq!(sorted.len(), 70);
    }
}
