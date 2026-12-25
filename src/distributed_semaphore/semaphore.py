import itertools
from dataclasses import dataclass
from typing import Callable, Dict, Optional


class SemaphoreFullError(Exception):
    pass


class LeaseNotFoundError(Exception):
    pass


class LeaseExpiredError(Exception):
    pass


@dataclass
class Lease:
    holder_id: str
    token: int
    expires_at: float


class DistributedSemaphore:
    """Semaforo distribuido baseado em leases com limite de N titulares
    concorrentes -- diferente de um lock distribuido comum (que permite
    apenas 1 titular por vez), um semaforo permite ate `max_permits`
    titulares simultaneos, util para limitar o uso concorrente de um
    recurso compartilhado escasso (ex: no maximo 5 conexoes simultaneas
    a um banco de dados legado, ou no maximo 3 jobs pesados rodando ao
    mesmo tempo em um cluster).

    Cada permissao concedida (`acquire`) tem um prazo de expiracao
    (lease); se o titular nao renovar (`renew`) a tempo, a permissao
    expira e pode ser concedida a outro solicitante -- isso evita que um
    titular que travou ou caiu (crash) prenda a permissao para sempre.
    Cada permissao recebe um token monotonicamente crescente (fencing
    token), para que um titular com lease expirado que tente agir tarde
    demais possa ser identificado e rejeitado por quem valida o token.
    """

    def __init__(self, max_permits: int, lease_duration_seconds: float, clock: Callable[[], float] = None):
        if max_permits < 1:
            raise ValueError("max_permits deve ser pelo menos 1")
        self._max_permits = max_permits
        self._lease_duration_seconds = lease_duration_seconds
        self._clock = clock or (lambda: 0.0)
        self._leases: Dict[str, Lease] = {}
        self._token_counter = itertools.count(1)

    def _evict_expired_leases(self) -> None:
        now = self._clock()
        expired_holders = [holder_id for holder_id, lease in self._leases.items() if lease.expires_at <= now]
        for holder_id in expired_holders:
            del self._leases[holder_id]

    def available_permits(self) -> int:
        self._evict_expired_leases()
        return self._max_permits - len(self._leases)

    def acquire(self, holder_id: str) -> int:
        """Concede uma permissao a `holder_id`, retornando o fencing
        token. Levanta `SemaphoreFullError` se nao houver permissoes
        disponiveis."""
        self._evict_expired_leases()

        if holder_id in self._leases:
            return self._leases[holder_id].token

        if len(self._leases) >= self._max_permits:
            raise SemaphoreFullError(
                f"todas as {self._max_permits} permissoes estao em uso"
            )

        token = next(self._token_counter)
        self._leases[holder_id] = Lease(
            holder_id=holder_id,
            token=token,
            expires_at=self._clock() + self._lease_duration_seconds,
        )
        return token

    def renew(self, holder_id: str, token: int) -> None:
        self._evict_expired_leases()

        lease = self._leases.get(holder_id)
        if lease is None:
            raise LeaseNotFoundError(f"nenhuma permissao ativa para '{holder_id}' (pode ter expirado)")
        if lease.token != token:
            raise LeaseExpiredError(
                f"token '{token}' nao corresponde ao token atual '{lease.token}' de '{holder_id}'"
            )

        lease.expires_at = self._clock() + self._lease_duration_seconds

    def release(self, holder_id: str) -> None:
        self._leases.pop(holder_id, None)

    def validate_token(self, holder_id: str, token: int) -> bool:
        """Verifica se `token` ainda e o token valido e atual para
        `holder_id` -- usado para rejeitar uma escrita tardia de um
        titular cujo lease ja expirou e foi reatribuido a outro."""
        self._evict_expired_leases()
        lease = self._leases.get(holder_id)
        return lease is not None and lease.token == token

    def active_holder_count(self) -> int:
        self._evict_expired_leases()
        return len(self._leases)
