# TPF · Sprint E2-03 — Réplica (`tpf-replica`)

Serviço de réplica voluntária (`tpf.ReplicaService`). Consulta também a documentação completa em [`../README.md`](../README.md).

## Como Executar uma Réplica

```powershell
cd Sprints\E2-3\tpf-replica

# 1.º registo (com token gerado no Discord via /replica-token):
.\run.ps1 <id> ws://localhost:8765 <quotaBytes> <token>

# Ligações seguintes (já registada em replicas.txt):
.\run.ps1 <id> ws://localhost:8765 <quotaBytes>
```

Exemplo para 3 réplicas com 10 MB de quota cada:
```powershell
.\run.ps1 r1 ws://localhost:8765 10485760 <TOKEN_1>
.\run.ps1 r2 ws://localhost:8765 10485760 <TOKEN_2>
.\run.ps1 r3 ws://localhost:8765 10485760 <TOKEN_3>
```
