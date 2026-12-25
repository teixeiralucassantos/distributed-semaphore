# Distributed Semaphore

Semaforo distribuido baseado em leases com limite de N titulares
concorrentes — diferente de um lock distribuido comum (que permite
apenas 1 titular por vez), permite ate `max_permits` titulares
simultaneos, com expiracao automatica e fencing tokens.

## Funcionalidades

- `acquire(holder_id)`: concede uma permissao, retornando um fencing
  token monotonicamente crescente; levanta `SemaphoreFullError` se todas
  as permissoes estiverem em uso. Idempotente: chamar de novo com o
  mesmo `holder_id` ja titular retorna o mesmo token.
- `renew(holder_id, token)`: estende o prazo da permissao antes que
  expire; levanta `LeaseNotFoundError` (titular desconhecido/expirado)
  ou `LeaseExpiredError` (token ja nao e o atual).
- `release(holder_id)`: libera a permissao manualmente.
- `validate_token(holder_id, token)`: confirma se um token ainda e valido
  — usado para rejeitar uma acao tardia de um titular cujo lease ja
  expirou e foi reatribuido a outro.
- Permissoes expiram automaticamente apos `lease_duration_seconds` sem
  renovacao, liberando espaco para outros solicitantes.

## Problema resolvido

Limitar o acesso concorrente a um recurso compartilhado escasso (ex: no
maximo 5 conexoes simultaneas a um banco de dados legado, ou 3 jobs
pesados rodando ao mesmo tempo em um cluster) exige mais que um simples
contador: se um titular travar ou cair sem liberar sua permissao, o
contador ficaria preso artificialmente abaixo da capacidade real para
sempre. O uso de leases com expiracao resolve isso — uma permissao nao
renovada a tempo e automaticamente liberada. O fencing token resolve o
problema correlato de acoes tardias: se um titular com lease ja expirado
(por exemplo, apos uma pausa longa de garbage collection) tentar agir
depois que sua permissao foi reatribuida a outro, o token antigo nao
bate mais com o token atual, permitindo que o sistema rejeite a acao
tardia antes que ela corrompa o estado compartilhado.

## Arquitetura

- `src/distributed_semaphore/semaphore.py` — `DistributedSemaphore`:
  mantem um dicionario `holder_id -> Lease` (token + instante de
  expiracao); toda operacao comeca removendo leases expirados antes de
  agir, mantendo o estado sempre consistente com o relogio atual
  (injetavel para testes deterministicos).

## Instalacao

```powershell
pip install -r requirements.txt
```

## Uso

```python
from distributed_semaphore.semaphore import DistributedSemaphore, SemaphoreFullError

semaforo = DistributedSemaphore(max_permits=3, lease_duration_seconds=30)

try:
    token = semaforo.acquire("worker-7")
    # ... usa o recurso compartilhado, renovando periodicamente:
    semaforo.renew("worker-7", token)
except SemaphoreFullError:
    aguardar_e_tentar_de_novo()
finally:
    semaforo.release("worker-7")
```

## Testes

```powershell
pytest -v
```

13 testes cobrindo concessao ate o limite maximo, rejeicao acima do
limite, liberacao manual, tokens crescentes, expiracao automatica de
lease, renovacao antes e depois da expiracao, rejeicao de token obsoleto,
validacao de token apos reatribuicao e idempotencia de `acquire` para o
mesmo titular.

## Limitacoes conhecidas

- Estado mantido em memoria de processo unico; uma implantacao real
  distribuida (multiplos processos competindo pelo mesmo semaforo)
  precisaria de um armazenamento compartilhado com operacoes atomicas
  (ex: Redis com Lua scripts, ou um banco com transacoes) para
  coordenacao entre processos.
- Nao implementa fila de espera (FIFO) para solicitantes quando o
  semaforo esta cheio; `acquire` falha imediatamente em vez de
  bloquear/esperar.

## Licenca

MIT
