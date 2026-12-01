import pytest

from kvstore import policy
from kvstore.vclock import DotSet, Order, Version, context_of, reconcile, relation


def V(value, actor, counter, *seen_dots):
    return Version(value, actor, counter, DotSet.of(*seen_dots))


def after(value, actor, counter, *read):
    """A version written by someone who had read exactly the versions in ``read``."""
    return Version(value, actor, counter, context_of(read))


def test_dotset_prefix_and_extras():
    s = DotSet.of(("a", 1), ("a", 2), ("a", 4))
    assert s.contains(("a", 1)) and s.contains(("a", 2)) and s.contains(("a", 4))
    assert not s.contains(("a", 3)) and not s.contains(("b", 1))
    assert s.add(("a", 3)) == DotSet({"a": (4, frozenset())})  # gap filled -> pure prefix
    assert s.max_counter("a") == 4 and s.max_counter("z") == 0
    u = DotSet({"a": (3, frozenset())}).union(DotSet({"a": (1, frozenset({5}))}))
    assert u == DotSet({"a": (3, frozenset({5}))})


def test_versions_are_hashable():
    v = V("x", "a", 1, ("b", 1))
    assert len({v, V("x", "a", 1, ("b", 1))}) == 1


def test_causal_successor_supersedes():
    base = V("x", "a", 1)
    nxt = after("y", "b", 1, base)
    assert relation(nxt, base) is Order.AFTER
    assert reconcile([base, nxt]) == [nxt]


def test_two_clients_without_reading_each_other_are_concurrent():
    base = V("x", "a", 1)
    p, q = after("p", "b", 1, base), after("q", "c", 1, base)
    assert relation(p, q) is Order.CONCURRENT
    assert {v.value for v in reconcile([base, p, q])} == {"p", "q"}


def test_same_client_on_two_contexts_is_concurrent():
    base = V("x", "c", 1)
    left, right = after("L", "c", 2, base), after("R", "c", 3, base)
    assert relation(left, right) is Order.CONCURRENT
    assert {v.value for v in reconcile([base, left, right])} == {"L", "R"}


def test_reading_a_later_write_does_not_imply_reading_earlier_ones():
    # Regression (code review): with max-counter contexts, reading (c,3) implied having read
    # (c,2), so a third client that only read the right side silently erased the left side.
    base = V("x", "c", 1)
    left = after("left", "c", 2, base)       # minority side
    right = after("right", "c", 3, base)     # majority side
    d = after("d", "d", 1, right)            # read only `right`
    assert {v.value for v in reconcile([base, left, right, d])} == {"left", "d"}


def test_readme_demo_plus_one_more_majority_add():
    # Regression (code review): eggs and jam (minority) must survive a later majority add
    # by the same session that never read them.
    milk = V('["milk"]', "c", 1)
    eggs = after('["eggs","milk"]', "c", 2, milk)
    jam = after('["eggs","jam","milk"]', "c", 3, eggs)
    bread = after('["bread","milk"]', "c", 4, milk)
    x = after('["bread","milk","x"]', "c", 5, bread)
    sib = reconcile([milk, eggs, jam, bread, x])
    assert {v.value for v in sib} == {'["eggs","jam","milk"]', '["bread","milk","x"]'}
    value, _ = policy.resolve(sib)
    assert policy.as_set(value) == {"bread", "eggs", "jam", "milk", "x"}


def test_reconcile_is_idempotent_and_order_free():
    base = V("x", "a", 1)
    p, q = after("p", "b", 1, base), after("q", "c", 1, base)
    r = after("r", "a", 2, p, q)
    vs = [base, p, q, q, r]
    assert reconcile(vs) == reconcile(list(reversed(vs))) == reconcile(reconcile(vs)) == [r]


def test_union_policy():
    assert policy.as_set('["a","b"]') == {"a", "b"}
    assert policy.as_set("plain") == {"plain"}
    assert policy.as_set('{"k": 1}') == {'{"k": 1}'}
    vs = [V('["a"]', "c1", 1), V('["b","c"]', "c2", 1), V("d", "c3", 2, ("c1", 1))]
    value, ctx = policy.resolve(vs)
    assert value == '["a", "b", "c", "d"]'
    for v in vs:
        assert ctx.contains(v.dot)


@pytest.mark.parametrize("order", [0, 1])
def test_union_policy_is_order_independent(order):
    vs = [V('["a"]', "x", 1), V('["b"]', "y", 1), V('["a","c"]', "z", 1)]
    assert policy.resolve(vs if order else list(reversed(vs)))[0] == policy.resolve(vs)[0]
