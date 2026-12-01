use serde::Serialize;

#[derive(Debug, Clone, Serialize)]
pub struct Summary {
    pub count: usize,
    pub succeeded: usize,
    pub loss_rate: f64,
    pub min_ms: Option<f64>,
    pub mean_ms: Option<f64>,
    pub p50_ms: Option<f64>,
    pub p95_ms: Option<f64>,
    pub max_ms: Option<f64>,
    pub stddev_ms: Option<f64>,
}

impl Summary {
    pub fn from_rtts(attempts: usize, values: &[f64]) -> Self {
        let mut sorted = values.to_vec();
        sorted.sort_by(|a, b| a.partial_cmp(b).unwrap());
        let mut summary = Self {
            count: attempts,
            succeeded: values.len(),
            loss_rate: if attempts == 0 {
                0.0
            } else {
                (attempts - values.len()) as f64 / attempts as f64
            },
            min_ms: sorted.first().copied(),
            mean_ms: None,
            p50_ms: percentile(&sorted, 0.50),
            p95_ms: percentile(&sorted, 0.95),
            max_ms: sorted.last().copied(),
            stddev_ms: None,
        };
        if !sorted.is_empty() {
            let mean = sorted.iter().sum::<f64>() / sorted.len() as f64;
            summary.mean_ms = Some(mean);
            summary.stddev_ms = Some(
                (sorted
                    .iter()
                    .map(|value| (value - mean).powi(2))
                    .sum::<f64>()
                    / sorted.len() as f64)
                    .sqrt(),
            );
        }
        summary
    }
}

fn percentile(sorted: &[f64], percentile: f64) -> Option<f64> {
    if sorted.is_empty() {
        return None;
    }
    let index = ((percentile * sorted.len() as f64).ceil() as usize).saturating_sub(1);
    sorted.get(index).copied()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn summarizes_rtt_and_loss() {
        let summary = Summary::from_rtts(5, &[40.0, 10.0, 30.0, 20.0]);
        assert_eq!(summary.count, 5);
        assert_eq!(summary.succeeded, 4);
        assert_eq!(summary.loss_rate, 0.2);
        assert_eq!(summary.min_ms, Some(10.0));
        assert_eq!(summary.mean_ms, Some(25.0));
        assert_eq!(summary.p50_ms, Some(20.0));
        assert_eq!(summary.p95_ms, Some(40.0));
        assert_eq!(summary.max_ms, Some(40.0));
    }
}
