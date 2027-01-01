//! The admission decision. The live proxy and the simulator both call this code,
//! so a simulated limit behaves exactly like the real one.

use serde::{Deserialize, Serialize};

/// What Foresight can change. `None` means the limit is off.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Policy {
    /// Retries allowed, as a percentage of first attempts.
    pub retry_percent: Option<u8>,
    /// Most requests that may be at the backend at once.
    pub inflight_limit: Option<u32>,
    /// Replicas to run on top of the normal number.
    pub extra_replicas: u8,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Verdict {
    Admit,
    RetryBudgetSpent,
    TooManyInflight,
}

/// Hundredths of a retry. A burst of this many retries is always allowed.
const BURST: u32 = 10 * 100;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Gate {
    policy: Policy,
    tokens: u32,
}

impl Gate {
    pub fn new(policy: Policy) -> Self {
        Self::with_tokens(policy, BURST)
    }

    pub fn with_tokens(policy: Policy, tokens: u32) -> Self {
        let mut gate = Self {
            policy,
            tokens: tokens.min(BURST),
        };
        gate.set(policy);
        gate
    }

    pub fn policy(&self) -> Policy {
        self.policy
    }

    pub fn tokens(&self) -> u32 {
        self.tokens
    }

    /// A zero budget must mean zero, so it also empties the saved burst.
    pub fn set(&mut self, policy: Policy) {
        self.policy = policy;
        if policy.retry_percent == Some(0) {
            self.tokens = 0;
        }
    }

    pub fn admit(&mut self, is_retry: bool, inflight: u32) -> Verdict {
        // First attempts earn retry allowance even if they are then refused.
        if !is_retry {
            let earned = self.policy.retry_percent.map_or(100, u32::from);
            self.tokens = (self.tokens + earned).min(BURST);
        }
        if self
            .policy
            .inflight_limit
            .is_some_and(|limit| inflight >= limit)
        {
            return Verdict::TooManyInflight;
        }
        if is_retry && self.policy.retry_percent.is_some() {
            if self.tokens < 100 {
                return Verdict::RetryBudgetSpent;
            }
            self.tokens -= 100;
        }
        Verdict::Admit
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn budget(percent: u8) -> Gate {
        Gate::new(Policy {
            retry_percent: Some(percent),
            ..Policy::default()
        })
    }

    #[test]
    fn no_policy_admits_everything() {
        let mut gate = Gate::new(Policy::default());
        for i in 0..10_000 {
            assert_eq!(gate.admit(i % 2 == 0, i), Verdict::Admit);
        }
    }

    #[test]
    fn budget_holds_over_a_long_run() {
        for percent in [0, 10, 20, 50, 100] {
            let mut gate = budget(percent);
            let mut retries = 0;
            for _ in 0..10_000 {
                assert_eq!(gate.admit(false, 0), Verdict::Admit);
                for _ in 0..3 {
                    retries += u32::from(gate.admit(true, 0) == Verdict::Admit);
                }
            }
            let allowed = 100 * u32::from(percent);
            let burst = if percent == 0 { 0 } else { 10 };
            assert!(retries >= allowed.saturating_sub(1), "{percent}: {retries}");
            assert!(retries <= allowed + burst, "{percent}: {retries}");
        }
    }

    #[test]
    fn inflight_limit_is_exact_and_spends_no_tokens() {
        let policy = Policy {
            retry_percent: Some(10),
            inflight_limit: Some(5),
            extra_replicas: 0,
        };
        let mut gate = Gate::new(policy);
        assert_eq!(gate.admit(true, 4), Verdict::Admit);
        let before = gate.tokens();
        assert_eq!(gate.admit(true, 5), Verdict::TooManyInflight);
        assert_eq!(gate.tokens(), before);
    }
}
