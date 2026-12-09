//! The opens of each [`CancelThenOpen`](rustrade_execution::order::request::CancelThenOpen) group,
//! held back until the cancels the group waits on are answered.
//!
//! Shared by the [`ExecutionManager`](crate::execution::manager::ExecutionManager) and the
//! [`SimRunner`](crate::execution::sim::SimRunner), so a live run and a backtest sequence a group,
//! and withdraw a held open, by the same rules.
//!
//! # Withdrawing a held open
//! A held open has not left, so the venue has never seen it. A cancel naming it is answered here as
//! cancelled, with no venue request, and the open leaves its group. A group whose cancels withdraw
//! held opens takes their place: it waits for everything the groups holding them wait for, as well
//! as for its own cancels, and its own [`OnCancelFailure`] decides its opens. So a stop moved as
//! `[cancel S1] -> [open S2]`, then replaced by an exit as `[cancel S2] -> [open exit]`, sends the
//! exit only once S1's cancel has succeeded: an exit sent while S1 might still fill could double the
//! position.

use fnv::FnvHashMap;
use rustrade_execution::order::{
    id::ClientOrderId,
    request::{OnCancelFailure, OrderRequestCancel, OrderRequestOpen},
};

/// The groups whose opens are held, keyed by the group id their cancels carry while in flight.
#[derive(Debug)]
pub(crate) struct HeldGroups<ExchangeKey, InstrumentKey> {
    held: FnvHashMap<u64, HeldGroup<ExchangeKey, InstrumentKey>>,
    /// The group holding each held open, by the open's client order id.
    holders: FnvHashMap<ClientOrderId, u64>,
    next: u64,
}

/// One group's opens, and what they wait for.
#[derive(Debug)]
struct HeldGroup<ExchangeKey, InstrumentKey> {
    /// How many of the group's own cancels are still unanswered.
    unanswered: usize,
    /// How many of the groups it took the place of a held open from are still held.
    inherited: usize,
    /// The groups that took the place of one of this group's held opens, released after it.
    heirs: Vec<u64>,
    /// The first cancel the group waits on, its own or inherited, whose answer was an error.
    failed: Option<ClientOrderId>,
    opens: Vec<OrderRequestOpen<ExchangeKey, InstrumentKey>>,
    on_cancel_failure: OnCancelFailure,
}

/// What [`HeldGroups::hold`] did with a group.
#[derive(Debug, PartialEq)]
pub(crate) enum Hold<ExchangeKey, InstrumentKey> {
    /// Held under this id: tag its cancels with it.
    Held(u64),
    /// Not held, because it waits on nothing: send these opens now. The `Engine` refuses a group
    /// without cancels, so this is a caller sending its own requests.
    Send(Vec<OrderRequestOpen<ExchangeKey, InstrumentKey>>),
}

/// The groups whose held opens a group's cancels withdrew, which that group inherits: from
/// [`HeldGroups::withdraw_cancels`], for [`HeldGroups::hold`].
#[derive(Debug, Default)]
pub(crate) struct Inherited(Vec<u64>);

impl Inherited {
    /// Whether the cancels withdrew no held open.
    pub(crate) fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

/// What to do with a released group's opens.
#[derive(Debug, PartialEq)]
pub(crate) enum Release<ExchangeKey, InstrumentKey> {
    /// Send them.
    Send(Vec<OrderRequestOpen<ExchangeKey, InstrumentKey>>),
    /// Answer each as dropped, because `cancel` failed.
    Drop {
        opens: Vec<OrderRequestOpen<ExchangeKey, InstrumentKey>>,
        cancel: ClientOrderId,
    },
}

impl<ExchangeKey, InstrumentKey> Default for HeldGroups<ExchangeKey, InstrumentKey> {
    fn default() -> Self {
        Self {
            held: FnvHashMap::default(),
            holders: FnvHashMap::default(),
            next: 0,
        }
    }
}

impl<ExchangeKey, InstrumentKey> HeldGroups<ExchangeKey, InstrumentKey>
where
    InstrumentKey: PartialEq,
{
    /// Whether no group is held.
    pub(crate) fn is_empty(&self) -> bool {
        self.held.is_empty()
    }

    /// Withdraw the held open `cid` on `instrument` from its group, if one is held, returning the
    /// group's id. The group still waits for its cancels, and releases what is left of its opens.
    pub(crate) fn withdraw(
        &mut self,
        cid: &ClientOrderId,
        instrument: &InstrumentKey,
    ) -> Option<u64> {
        let id = *self.holders.get(cid)?;
        let group = self.held.get_mut(&id)?;
        let position = group
            .opens
            .iter()
            .position(|open| open.key.cid == *cid && open.key.instrument == *instrument)?;
        group.opens.remove(position);
        self.holders.remove(cid);
        Some(id)
    }

    /// Withdraw the held open each of a group's `cancels` names, taking those cancels out of
    /// `cancels`, which keeps the ones to send. Returns the cancels taken, each to be answered by
    /// [`cancelled_unsent`](crate::execution::request::cancelled_unsent), and the groups the opens
    /// were held in, which the group inherits when [`hold`](Self::hold) is called next.
    pub(crate) fn withdraw_cancels(
        &mut self,
        cancels: &mut Vec<OrderRequestCancel<ExchangeKey, InstrumentKey>>,
    ) -> (
        Vec<OrderRequestCancel<ExchangeKey, InstrumentKey>>,
        Inherited,
    ) {
        if self.holders.is_empty() {
            return (Vec::new(), Inherited::default());
        }
        let mut inherited = Vec::new();
        let withdrawn = cancels
            .extract_if(.., |cancel| {
                match self.withdraw(&cancel.key.cid, &cancel.key.instrument) {
                    Some(group) => {
                        inherited.push(group);
                        true
                    }
                    None => false,
                }
            })
            .collect();
        (withdrawn, Inherited(inherited))
    }

    /// Hold `opens` until `cancels` of the group's own cancels have been answered and every group
    /// in `inherited` has been released, the groups whose held opens this group's cancels withdrew.
    /// Call it straight after [`withdraw_cancels`](Self::withdraw_cancels), before any answer can
    /// release one of those groups.
    ///
    /// An open under a client order id another held open already has replaces it as the one a
    /// cancel withdraws. The `Engine` never sends one: it refuses an open under an id in use.
    pub(crate) fn hold(
        &mut self,
        opens: Vec<OrderRequestOpen<ExchangeKey, InstrumentKey>>,
        on_cancel_failure: OnCancelFailure,
        cancels: usize,
        inherited: Inherited,
    ) -> Hold<ExchangeKey, InstrumentKey> {
        let Inherited(mut inherited) = inherited;
        debug_assert!(
            inherited.iter().all(|group| self.held.contains_key(group)),
            "an inherited group was released before the group inheriting it was held"
        );
        // Were one released, waiting for it would hold this group for good.
        inherited.retain(|group| self.held.contains_key(group));
        inherited.sort_unstable();
        inherited.dedup();
        if cancels == 0 && inherited.is_empty() {
            return Hold::Send(opens);
        }

        let id = self.next;
        self.next = self.next.wrapping_add(1);
        for group in &inherited {
            if let Some(group) = self.held.get_mut(group) {
                group.heirs.push(id);
            }
        }
        for open in &opens {
            self.holders.insert(open.key.cid.clone(), id);
        }
        self.held.insert(
            id,
            HeldGroup {
                unanswered: cancels,
                inherited: inherited.len(),
                heirs: Vec::new(),
                failed: None,
                opens,
                on_cancel_failure,
            },
        );
        Hold::Held(id)
    }

    /// Record that `group`'s cancel `cid` has been answered, `failed` or not. Returns what to do
    /// with the opens of each group that answer releases, in order: `group` itself once that was
    /// the last thing it waited for, then each group that took the place of one of its held opens
    /// and waited for nothing else. A failure is passed on to those groups, each of which decides
    /// its opens by its own [`OnCancelFailure`]. A group left with no opens releases nothing.
    pub(crate) fn answer(
        &mut self,
        group: u64,
        cid: ClientOrderId,
        failed: bool,
    ) -> Vec<Release<ExchangeKey, InstrumentKey>> {
        let Some(entry) = self.held.get_mut(&group) else {
            return Vec::new();
        };
        if failed && entry.failed.is_none() {
            entry.failed = Some(cid);
        }
        entry.unanswered = entry.unanswered.saturating_sub(1);
        if entry.unanswered > 0 || entry.inherited > 0 {
            return Vec::new();
        }

        // Each group here waits for nothing more: `group`, then each heir once its last wait
        // ends, in the order they were released.
        let mut releases = Vec::new();
        let mut ready = vec![group];
        let mut next = 0;
        while let Some(&id) = ready.get(next) {
            next += 1;
            let Some(HeldGroup {
                heirs,
                failed,
                opens,
                on_cancel_failure,
                ..
            }) = self.held.remove(&id)
            else {
                continue;
            };
            for open in &opens {
                if self.holders.get(&open.key.cid) == Some(&id) {
                    self.holders.remove(&open.key.cid);
                }
            }
            for heir in heirs {
                if let Some(entry) = self.held.get_mut(&heir) {
                    entry.inherited = entry.inherited.saturating_sub(1);
                    if entry.failed.is_none() {
                        entry.failed.clone_from(&failed);
                    }
                    if entry.unanswered == 0 && entry.inherited == 0 {
                        ready.push(heir);
                    }
                }
            }
            if opens.is_empty() {
                continue;
            }
            releases.push(match (failed, on_cancel_failure) {
                (Some(cancel), OnCancelFailure::DropOpens) => Release::Drop { opens, cancel },
                (None, _) | (Some(_), OnCancelFailure::SendOpens) => Release::Send(opens),
            });
        }
        releases
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)] // Test code: panics on bad input are acceptable
mod tests {
    use super::*;
    use rust_decimal_macros::dec;
    use rustrade_execution::order::{
        OrderKey, OrderKind, TimeInForce, id::StrategyId, request::RequestOpen,
    };
    use rustrade_instrument::Side;

    type Groups = HeldGroups<u8, u8>;

    fn open(cid: &str) -> OrderRequestOpen<u8, u8> {
        OrderRequestOpen {
            key: OrderKey {
                exchange: 0,
                instrument: 0,
                strategy: StrategyId::new("test"),
                cid: ClientOrderId::new(cid),
            },
            state: RequestOpen::new(
                Side::Sell,
                None,
                dec!(1),
                OrderKind::Market,
                TimeInForce::ImmediateOrCancel,
            ),
        }
    }

    fn cid(cid: &str) -> ClientOrderId {
        ClientOrderId::new(cid)
    }

    /// The client order ids each release carries, and whether it sends them, or drops them naming
    /// the cancel that failed.
    fn described(releases: Vec<Release<u8, u8>>) -> Vec<String> {
        let cids = |opens: Vec<OrderRequestOpen<u8, u8>>| {
            opens
                .into_iter()
                .map(|open| open.key.cid.to_string())
                .collect::<Vec<_>>()
                .join(",")
        };
        releases
            .into_iter()
            .map(|release| match release {
                Release::Send(opens) => format!("send {}", cids(opens)),
                Release::Drop { opens, cancel } => format!("drop {} ({cancel})", cids(opens)),
            })
            .collect()
    }

    fn held(
        groups: &mut Groups,
        opens: &[&str],
        policy: OnCancelFailure,
        cancels: usize,
        inherited: &[u64],
    ) -> u64 {
        match groups.hold(
            opens.iter().map(|cid| open(cid)).collect(),
            policy,
            cancels,
            Inherited(inherited.to_vec()),
        ) {
            Hold::Held(id) => id,
            Hold::Send(_) => panic!("the group should be held"),
        }
    }

    #[test]
    fn a_group_waiting_on_nothing_is_sent_at_once() {
        let mut groups = Groups::default();
        let sent = groups.hold(
            vec![open("exit")],
            OnCancelFailure::DropOpens,
            0,
            Inherited::default(),
        );
        assert_eq!(sent, Hold::Send(vec![open("exit")]));
        assert!(groups.is_empty());
    }

    #[test]
    fn a_group_is_released_by_its_last_cancel() {
        let mut groups = Groups::default();
        let g = held(&mut groups, &["exit"], OnCancelFailure::DropOpens, 2, &[]);
        assert!(!groups.is_empty());
        assert!(groups.answer(g, cid("a"), false).is_empty());
        assert_eq!(described(groups.answer(g, cid("b"), false)), ["send exit"]);
        assert!(groups.is_empty());
        assert_eq!(
            groups.withdraw(&cid("exit"), &0),
            None,
            "a released open is not held"
        );
    }

    #[test]
    fn a_withdrawn_open_leaves_its_group_and_the_rest_follow_the_group() {
        let mut groups = Groups::default();
        let g = held(
            &mut groups,
            &["one", "two"],
            OnCancelFailure::DropOpens,
            1,
            &[],
        );
        assert_eq!(groups.withdraw(&cid("one"), &0), Some(g));
        assert_eq!(groups.withdraw(&cid("one"), &0), None, "withdrawn once");
        assert_eq!(groups.withdraw(&cid("two"), &1), None, "another instrument");
        assert_eq!(
            described(groups.answer(g, cid("stop"), true)),
            ["drop two (stop)"]
        );
    }

    /// An open under a client order id an earlier held open has replaces it, so releasing the
    /// earlier group leaves the later one's open to be withdrawn.
    #[test]
    fn releasing_a_group_keeps_a_later_groups_open_under_the_same_id() {
        let mut groups = Groups::default();
        let first = held(&mut groups, &["s2"], OnCancelFailure::DropOpens, 1, &[]);
        let second = held(&mut groups, &["s2"], OnCancelFailure::DropOpens, 1, &[]);
        assert_eq!(
            described(groups.answer(first, cid("a"), false)),
            ["send s2"]
        );
        assert_eq!(groups.withdraw(&cid("s2"), &0), Some(second));
    }

    #[test]
    fn a_group_left_with_no_opens_releases_nothing() {
        let mut groups = Groups::default();
        let g = held(&mut groups, &["s2"], OnCancelFailure::DropOpens, 1, &[]);
        groups.withdraw(&cid("s2"), &0);
        assert!(groups.answer(g, cid("s1"), false).is_empty());
        assert!(groups.is_empty());
    }

    /// The issue's case: the exit waits for S1's cancel, and S1's outcome decides it under the
    /// exit's own group's policy.
    #[test]
    fn an_heir_waits_for_the_group_it_withdrew_from() {
        for (s1_failed, policy, expected) in [
            (false, OnCancelFailure::DropOpens, "send exit"),
            (true, OnCancelFailure::DropOpens, "drop exit (s1)"),
            (true, OnCancelFailure::SendOpens, "send exit"),
        ] {
            let mut groups = Groups::default();
            // The earlier group's own policy is not the heir's.
            let g1 = held(&mut groups, &["s2"], OnCancelFailure::SendOpens, 1, &[]);
            let from = groups.withdraw(&cid("s2"), &0).unwrap();
            let g2 = held(&mut groups, &["exit"], policy, 0, &[from]);
            assert_ne!(g1, g2);
            assert_eq!(
                described(groups.answer(g1, cid("s1"), s1_failed)),
                [expected],
                "s1 failed: {s1_failed}, {policy:?}"
            );
            assert!(groups.is_empty());
        }
    }

    /// An heir with cancels of its own waits on them too, whichever is answered last.
    #[test]
    fn an_heir_waits_for_its_own_cancels_and_the_inherited_ones() {
        let mut groups = Groups::default();
        let g1 = held(&mut groups, &["s2"], OnCancelFailure::DropOpens, 1, &[]);
        groups.withdraw(&cid("s2"), &0);
        let g2 = held(&mut groups, &["exit"], OnCancelFailure::DropOpens, 1, &[g1]);
        assert!(
            groups.answer(g2, cid("rest"), true).is_empty(),
            "waits for s1"
        );
        assert_eq!(
            described(groups.answer(g1, cid("s1"), false)),
            ["drop exit (rest)"]
        );

        let mut groups = Groups::default();
        let g1 = held(&mut groups, &["s2"], OnCancelFailure::DropOpens, 1, &[]);
        groups.withdraw(&cid("s2"), &0);
        let g2 = held(&mut groups, &["exit"], OnCancelFailure::DropOpens, 1, &[g1]);
        assert!(
            groups.answer(g1, cid("s1"), false).is_empty(),
            "waits for rest"
        );
        assert_eq!(
            described(groups.answer(g2, cid("rest"), false)),
            ["send exit"]
        );
    }

    /// The earlier group releases its own remaining opens first, then its heirs, and a chain of
    /// heirs is released in turn, each inheriting the failure.
    #[test]
    fn heirs_are_released_after_the_group_and_in_turn() {
        let mut groups = Groups::default();
        let g1 = held(
            &mut groups,
            &["s2", "other"],
            OnCancelFailure::DropOpens,
            1,
            &[],
        );
        groups.withdraw(&cid("s2"), &0);
        let g2 = held(&mut groups, &["exit"], OnCancelFailure::DropOpens, 0, &[g1]);
        groups.withdraw(&cid("exit"), &0);
        held(
            &mut groups,
            &["final"],
            OnCancelFailure::DropOpens,
            0,
            &[g2],
        );
        assert_eq!(
            described(groups.answer(g1, cid("s1"), true)),
            ["drop other (s1)", "drop final (s1)"]
        );
        assert!(groups.is_empty());
    }

    /// A group whose cancels withdraw several held opens of one group inherits it once.
    #[test]
    fn a_group_inherited_twice_counts_once() {
        let mut groups = Groups::default();
        let g1 = held(&mut groups, &["a", "b"], OnCancelFailure::DropOpens, 1, &[]);
        let from = [
            groups.withdraw(&cid("a"), &0).unwrap(),
            groups.withdraw(&cid("b"), &0).unwrap(),
        ];
        held(&mut groups, &["exit"], OnCancelFailure::DropOpens, 0, &from);
        assert_eq!(
            described(groups.answer(g1, cid("s1"), false)),
            ["send exit"]
        );
        assert!(groups.is_empty());
    }

    /// The heir waits for the earlier group to be released, not only for its cancels still
    /// unanswered when the heir was held: a failure that group already recorded decides the heir
    /// too, under the heir's own policy, as it would have decided the held open.
    #[test]
    fn a_failure_the_earlier_group_already_recorded_reaches_the_heir() {
        for (policy, expected) in [
            (OnCancelFailure::DropOpens, "drop exit (a)"),
            (OnCancelFailure::SendOpens, "send exit"),
        ] {
            let mut groups = Groups::default();
            let g1 = held(&mut groups, &["s2"], OnCancelFailure::SendOpens, 2, &[]);
            assert!(groups.answer(g1, cid("a"), true).is_empty(), "b unanswered");
            let from = groups.withdraw(&cid("s2"), &0).unwrap();
            held(&mut groups, &["exit"], policy, 0, &[from]);
            assert_eq!(
                described(groups.answer(g1, cid("b"), false)),
                [expected],
                "{policy:?}"
            );
            assert!(groups.is_empty());
        }
    }

    /// The cancels naming held opens leave the group's cancels and withdraw those opens; the rest
    /// stay, to be sent.
    #[test]
    fn withdrawn_cancels_leave_the_group_and_the_rest_stay() {
        let cancel = |cid: &str| OrderRequestCancel {
            key: open(cid).key,
            state: rustrade_execution::order::request::RequestCancel { id: None },
        };
        let mut groups = Groups::default();
        let mut cancels = vec![cancel("resting")];
        let (withdrawn, inherited) = groups.withdraw_cancels(&mut cancels);
        assert!(withdrawn.is_empty() && inherited.is_empty(), "nothing held");
        assert_eq!(cancels.len(), 1);

        let g1 = held(
            &mut groups,
            &["s2", "s3"],
            OnCancelFailure::DropOpens,
            1,
            &[],
        );
        let mut cancels = vec![cancel("resting"), cancel("s2"), cancel("s3")];
        let (withdrawn, inherited) = groups.withdraw_cancels(&mut cancels);
        let cids = |cancels: &[OrderRequestCancel<u8, u8>]| {
            cancels
                .iter()
                .map(|cancel| cancel.key.cid.to_string())
                .collect::<Vec<_>>()
        };
        assert_eq!(cids(&withdrawn), ["s2", "s3"]);
        assert_eq!(cids(&cancels), ["resting"]);
        assert!(!inherited.is_empty());
        assert_eq!(inherited.0, [g1, g1]);
        assert!(
            groups.answer(g1, cid("s1"), false).is_empty(),
            "no opens left"
        );
    }
}
