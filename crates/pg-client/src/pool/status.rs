#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct PoolStatus {
    pub idle: usize,
    pub active: usize,
    pub pending: usize,
    pub total_created: u64,
    pub max_size: usize,
    pub closed: bool,
}

impl PoolStatus {
    pub fn total(&self) -> usize {
        self.idle + self.active + self.pending
    }

    pub fn available(&self) -> usize {
        self.max_size.saturating_sub(self.total())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_pool_status_total() {
        let status = PoolStatus {
            idle: 3,
            active: 5,
            pending: 2,
            total_created: 10,
            max_size: 20,
            closed: false,
        };
        assert_eq!(status.total(), 10);
    }

    #[test]
    fn test_pool_status_available() {
        let status = PoolStatus {
            idle: 3,
            active: 5,
            pending: 0,
            total_created: 10,
            max_size: 20,
            closed: false,
        };
        assert_eq!(status.available(), 12);
    }

    #[test]
    fn test_pool_status_available_saturating() {
        let status = PoolStatus {
            idle: 10,
            active: 15,
            pending: 1,
            total_created: 25,
            max_size: 20,
            closed: false,
        };
        assert_eq!(status.available(), 0);
    }
}
