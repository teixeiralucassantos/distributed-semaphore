import pytest

from distributed_semaphore.semaphore import (
    DistributedSemaphore,
    SemaphoreFullError,
    LeaseNotFoundError,
    LeaseExpiredError,
)


def make_clock(start=0.0):
    state = {"now": start}

    def clock():
        return state["now"]

    def advance(seconds):
        state["now"] += seconds

    return clock, advance


def test_acquire_grants_permit_up_to_max_permits():
    semaphore = DistributedSemaphore(max_permits=2, lease_duration_seconds=60)
    semaphore.acquire("worker-1")
    semaphore.acquire("worker-2")
    assert semaphore.active_holder_count() == 2


def test_acquire_beyond_max_permits_raises():
    semaphore = DistributedSemaphore(max_permits=2, lease_duration_seconds=60)
    semaphore.acquire("worker-1")
    semaphore.acquire("worker-2")
    with pytest.raises(SemaphoreFullError):
        semaphore.acquire("worker-3")


def test_release_frees_a_permit_for_another_holder():
    semaphore = DistributedSemaphore(max_permits=1, lease_duration_seconds=60)
    semaphore.acquire("worker-1")
    semaphore.release("worker-1")
    token = semaphore.acquire("worker-2")
    assert token > 0


def test_tokens_are_monotonically_increasing():
    semaphore = DistributedSemaphore(max_permits=5, lease_duration_seconds=60)
    token_a = semaphore.acquire("worker-a")
    token_b = semaphore.acquire("worker-b")
    assert token_b > token_a


def test_expired_lease_frees_permit_automatically():
    clock, advance = make_clock()
    semaphore = DistributedSemaphore(max_permits=1, lease_duration_seconds=10, clock=clock)
    semaphore.acquire("worker-1")

    advance(11)  # lease expirou
    token = semaphore.acquire("worker-2")  # deve conseguir, pois worker-1 expirou
    assert token > 0
    assert semaphore.active_holder_count() == 1


def test_renew_extends_lease_before_expiry():
    clock, advance = make_clock()
    semaphore = DistributedSemaphore(max_permits=1, lease_duration_seconds=10, clock=clock)
    token = semaphore.acquire("worker-1")

    advance(8)
    semaphore.renew("worker-1", token)

    advance(8)  # 16s desde a criacao, mas so 8s desde a renovacao
    assert semaphore.active_holder_count() == 1


def test_renew_with_unknown_holder_raises():
    semaphore = DistributedSemaphore(max_permits=1, lease_duration_seconds=10)
    with pytest.raises(LeaseNotFoundError):
        semaphore.renew("fantasma", token=1)


def test_renew_with_stale_token_raises():
    clock, advance = make_clock()
    semaphore = DistributedSemaphore(max_permits=1, lease_duration_seconds=10, clock=clock)
    old_token = semaphore.acquire("worker-1")

    advance(11)  # lease expira
    new_token = semaphore.acquire("worker-1")  # novo lease, novo token

    with pytest.raises(LeaseExpiredError):
        semaphore.renew("worker-1", old_token)  # titular tardio com token velho


def test_validate_token_returns_true_for_current_token():
    semaphore = DistributedSemaphore(max_permits=1, lease_duration_seconds=60)
    token = semaphore.acquire("worker-1")
    assert semaphore.validate_token("worker-1", token) is True


def test_validate_token_returns_false_for_stale_token_after_reassignment():
    clock, advance = make_clock()
    semaphore = DistributedSemaphore(max_permits=1, lease_duration_seconds=10, clock=clock)
    old_token = semaphore.acquire("worker-1")

    advance(11)
    semaphore.acquire("worker-2")  # permissao foi reatribuida apos expiracao

    assert semaphore.validate_token("worker-1", old_token) is False


def test_available_permits_reflects_current_usage():
    semaphore = DistributedSemaphore(max_permits=3, lease_duration_seconds=60)
    assert semaphore.available_permits() == 3
    semaphore.acquire("worker-1")
    assert semaphore.available_permits() == 2


def test_acquire_is_idempotent_for_same_holder():
    semaphore = DistributedSemaphore(max_permits=1, lease_duration_seconds=60)
    token_first = semaphore.acquire("worker-1")
    token_second = semaphore.acquire("worker-1")  # mesmo titular, chama de novo
    assert token_first == token_second
    assert semaphore.active_holder_count() == 1


def test_invalid_max_permits_raises():
    with pytest.raises(ValueError):
        DistributedSemaphore(max_permits=0, lease_duration_seconds=60)
