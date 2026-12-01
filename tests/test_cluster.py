"""End-to-end tests against a real 3-process cluster."""

import threading
import time

import pytest

from kvstore import policy
from kvstore.client import KVClient
from kvstore.cluster import LocalCluster


@pytest.fixture(scope="module")
def cluster(tmp_path_factory):
    c = LocalCluster(n=3, base_port=52051, timeout_ms=300, anti_entropy_s=0.3,
                     log_dir=tmp_path_factory.mktemp("logs"))
    with c:
        yield c


@pytest.fixture(autouse=True)
def clean(cluster):
    cluster.heal()
    cluster.set_delay(0, 0)
    cluster.reset()
    yield


def wait_until(pred, timeout=5.0):
    end = time.time() + timeout
    while time.time() < end:
        if pred():
            return True
        time.sleep(0.05)
    return False


def test_put_get_three_replicas(cluster):
    c = KVClient(cluster.addrs)
    assert c.put("k", "v1", w=3).ok
    g = c.get("k", r=3)
    assert g.ok and [v.value for v in g.versions] == ["v1"]
    assert all(len(vs) == 1 for vs in cluster.inspect("k").values())


def test_r_w_bounds_rejected(cluster):
    c = KVClient(cluster.addrs)
    assert not c.put("k", "v", w=4).ok
    assert not c.get("k", r=0).ok


def test_causal_overwrite_has_no_conflict(cluster):
    c = KVClient(cluster.addrs)
    c.put("k", "v1", w=3)
    g = c.get("k", r=2)
    c.put("k", "v2", context=g.context, w=3)
    g = c.get("k", r=3)
    assert [v.value for v in g.versions] == ["v2"]


def test_concurrent_writes_are_all_returned(cluster):
    base = KVClient(cluster.addrs, client_id="base")
    base.put("k", "v0", w=3)
    ctx = base.get("k", r=3).context
    clients = [KVClient(cluster.addrs, client_id=f"w{i}") for i in range(4)]
    ts = [threading.Thread(target=cl.put, args=("k", f"v{i + 1}", ctx, 3)) for i, cl in enumerate(clients)]
    [t.start() for t in ts]
    [t.join() for t in ts]
    g = base.get("k", r=3)
    assert sorted(v.value for v in g.versions) == ["v1", "v2", "v3", "v4"]
    # reconcile with the union policy: one version, superseding all four
    _, p, val = base.reconcile("k", r=3, w=3)
    assert p.ok and val == policy.encode({"v1", "v2", "v3", "v4"})
    g = base.get("k", r=3)
    assert [v.value for v in g.versions] == [val]


def test_partition_availability_and_union_after_heal(cluster):
    a = KVClient({"n1": cluster.addrs["n1"]}, client_id="left")
    b = KVClient({k: cluster.addrs[k] for k in ("n2", "n3")}, client_id="right")
    a.put("cart", policy.encode({"base"}), w=3)
    ctx_a = a.get("cart", r=3).context
    ctx_b = b.get("cart", r=3).context
    cluster.partition(["n1"], ["n2", "n3"])
    # minority side: W=2 cannot be met, W=1 can
    assert not a.put("cart", policy.encode({"base", "L"}), context=ctx_a, w=2).ok
    assert a.put("cart", policy.encode({"base", "L"}), context=ctx_a, w=1).ok
    # majority side: W=2 is met
    assert b.put("cart", policy.encode({"base", "R"}), context=ctx_b, w=2).ok
    cluster.heal()
    # Anti-entropy spreads every version everywhere and all are kept as siblings: the
    # majority write, the minority's W=1 write, and the minority's failed W=2 write (stored on
    # n1 and not rolled back). The two minority writes came from the same read, so they are
    # concurrent with each other too.
    assert wait_until(lambda: all(len(vs) == 3 for vs in cluster.inspect("cart").values()))
    g, p, val = b.reconcile("cart", r=3, w=3)
    assert len(g.versions) == 3 and p.ok
    assert policy.as_set(val) == {"base", "L", "R"}
    assert wait_until(lambda: all([v.value for v in vs] == [val] for vs in cluster.inspect("cart").values()))


def test_one_client_writing_both_sides_keeps_both(cluster):
    c = KVClient(cluster.addrs, client_id="roamer")
    c.put("k", "base", w=3)
    ctx = c.get("k", r=3).context
    cluster.partition(["n1"], ["n2", "n3"])
    assert c.put("k", "left", context=ctx, w=1, node="n1").ok
    assert c.put("k", "right", context=ctx, w=2, node="n2").ok
    cluster.heal()
    assert wait_until(lambda: all(len(vs) == 2 for vs in cluster.inspect("k").values()))
    assert sorted(v.value for v in c.get("k", r=3).versions) == ["left", "right"]


def test_stale_read_possible_with_small_quorums(cluster):
    cluster.set_delay(80, 0)
    c = KVClient(cluster.addrs)
    assert c.put("s", "new", w=1, node="n1").ok
    g = c.get("s", r=1, node="n2")  # replication to n2 still in flight
    assert g.ok and g.versions == []
    g = c.get("s", r=3, node="n2")  # R + W > N would have caught it; R=3 sees n1's copy
    assert [v.value for v in g.versions] == ["new"]


def test_readme_demo_then_more_majority_writes_loses_nothing(cluster):
    # Regression (code review): one session adds eggs and jam on the minority side, then
    # bread and x on the majority side; nothing written on the minority may disappear.
    c = KVClient(cluster.addrs, client_id="demo")
    assert c.add("cart", "milk", w=3)[1].ok
    cluster.partition(["n1"], ["n2", "n3"])
    assert c.add("cart", "eggs", r=1, w=1, node="n1")[1].ok
    assert not c.add("cart", "jam", r=1, w=2, node="n1")[1].ok   # failed, not rolled back
    assert c.add("cart", "bread", r=2, w=2, node="n2")[1].ok
    assert c.add("cart", "x", r=2, w=2, node="n2")[1].ok
    cluster.heal()
    assert wait_until(lambda: all(len(vs) == 2 for vs in cluster.inspect("cart").values()))
    _, p, val = c.reconcile("cart", r=3, w=3)
    assert p.ok and policy.as_set(val) == {"milk", "eggs", "jam", "bread", "x"}


def test_two_clients_through_the_same_node_are_both_kept(cluster):
    # The classic vector-clock pitfall: both writes are stamped by n2 from the same read.
    base = KVClient(cluster.addrs, client_id="base")
    base.put("k", "v0", w=3, node="n2")
    ctx = base.get("k", r=3).context
    alice = KVClient(cluster.addrs, client_id="alice").put("k", "alice", context=ctx, w=3, node="n2")
    bob = KVClient(cluster.addrs, client_id="bob").put("k", "bob", context=ctx, w=3, node="n2")
    assert alice.version.node == bob.version.node == "n2"
    assert sorted(v.value for v in base.get("k", r=3).versions) == ["alice", "bob"]


def test_each_node_keeps_a_size_3_vector_clock(cluster):
    c = KVClient(cluster.addrs)
    for node in ("n1", "n2", "n3"):
        assert c.put("k", node, w=3, node=node).ok
    from kvstore.cluster import cluster_admin_inspect
    _, clocks = cluster_admin_inspect(cluster.addrs, "k", with_clocks=True)
    for clock in clocks.values():
        assert set(clock) <= {"n1", "n2", "n3"} and all(v >= 1 for v in clock.values())


def test_local_cluster_does_not_touch_cli_cluster_file(cluster):
    from kvstore.cluster import CLUSTER_FILE
    assert not CLUSTER_FILE.exists() or "52051" not in CLUSTER_FILE.read_text()
