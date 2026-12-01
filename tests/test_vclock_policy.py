import pytest

from kvstore import policy
from kvstore.vclock import Order, Version, compare, context_of, covers, merge, reconcile, relation


def V(value, node, counter, **ctx):
    return Version(value, node, counter, dict(ctx))


def test_classic_vector_clock_compare_and_merge():
    assert compare({}, {}) is Order.EQUAL
    assert compare({"n1": 1}, {"n1": 2}) is Order.BEFORE
    assert compare({"n1": 2, "n2": 1}, {"n1": 1}) is Order.AFTER
    assert compare({"n1": 1}, {"n2": 1}) is Order.CONCURRENT
    assert merge({"n1": 1, "n2": 5}, {"n1": 4}) == {"n1": 4, "n2": 5}


def test_clock_has_one_entry_per_node():
    v = V("x", "n2", 3, n1=2, n2=1)
    assert v.clock == {"n1": 2, "n2": 3}
    assert covers(v.clock, ("n2", 3)) and not covers(v.clock, ("n3", 1))


def test_causal_successor_supersedes():
    base = V("x", "n1", 1)
    nxt = V("y", "n2", 1, **base.clock)
    assert relation(nxt, base) is Order.AFTER
    assert reconcile([base, nxt]) == [nxt]


def test_writes_from_different_nodes_without_reading_each_other_are_concurrent():
    base = V("x", "n1", 1)
    p, q = V("p", "n1", 2, **base.clock), V("q", "n2", 1, **base.clock)
    assert relation(p, q) is Order.CONCURRENT
    assert {v.value for v in reconcile([base, p, q])} == {"p", "q"}


def test_two_writes_through_the_same_node_from_the_same_read_are_concurrent():
    # Plain vector clocks get this wrong: {n2:2} < {n2:3} looks ordered, dropping Alice's
    # write. Comparing context against dot keeps both.
    base = V("x", "n2", 1)
    alice = V("alice", "n2", 2, **base.clock)
    bob = V("bob", "n2", 3, **base.clock)
    assert compare(alice.clock, bob.clock) is Order.BEFORE       # the plain-clock answer
    assert relation(alice, bob) is Order.CONCURRENT                # our answer
    assert {v.value for v in reconcile([base, alice, bob])} == {"alice", "bob"}


def test_readme_demo_plus_one_more_majority_add():
    # Regression (code review): eggs/jam on the minority must survive later majority writes.
    milk = V('["milk"]', "n2", 1)
    eggs = V('["eggs","milk"]', "n1", 1, **milk.clock)
    jam = V('["eggs","jam","milk"]', "n1", 2, **eggs.clock)
    bread = V('["bread","milk"]', "n2", 2, **milk.clock)
    x = V('["bread","milk","x"]', "n2", 3, **bread.clock)
    sib = reconcile([milk, eggs, jam, bread, x])
    assert {v.value for v in sib} == {'["eggs","jam","milk"]', '["bread","milk","x"]'}
    value, _ = policy.resolve(sib)
    assert policy.as_set(value) == {"bread", "eggs", "jam", "milk", "x"}


def test_reconcile_is_idempotent_and_order_free():
    base = V("x", "n1", 1)
    p, q = V("p", "n2", 1, **base.clock), V("q", "n3", 1, **base.clock)
    r = V("r", "n1", 2, **context_of([p, q]))
    vs = [base, p, q, q, r]
    assert reconcile(vs) == reconcile(list(reversed(vs))) == reconcile(reconcile(vs)) == [r]


def test_versions_are_hashable():
    assert len({V("x", "n1", 1), V("x", "n1", 1)}) == 1


def test_union_policy():
    assert policy.as_set('["a","b"]') == {"a", "b"}
    assert policy.as_set("plain") == {"plain"}
    assert policy.as_set('{"k": 1}') == {'{"k": 1}'}
    vs = [V('["a"]', "n1", 1), V('["b","c"]', "n2", 1), V("d", "n3", 2, n1=1)]
    value, ctx = policy.resolve(vs)
    assert value == '["a", "b", "c", "d"]'
    assert ctx == {"n1": 1, "n2": 1, "n3": 2}


@pytest.mark.parametrize("order", [0, 1])
def test_union_policy_is_order_independent(order):
    vs = [V('["a"]', "n1", 1), V('["b"]', "n2", 1), V('["a","c"]', "n3", 1)]
    assert policy.resolve(vs if order else list(reversed(vs)))[0] == policy.resolve(vs)[0]
