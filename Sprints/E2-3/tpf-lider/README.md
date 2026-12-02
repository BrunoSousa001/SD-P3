# TPF · Sprint E2-03 — Líder (`tpf-lider`)

Consulta o documento completo da arquitetura, formato das mensagens, instruções de execução de N réplicas, concorrência entre threads e respostas às questões de reflexão em [`../README.md`](../README.md) (também replicado abaixo para conveniência).

---

## 1. Formato de Todas as Mensagens do Protocolo

Todas as mensagens que circulam no WebSocket são linhas de texto UTF-8 com campos separados por `;` e dados binários codificados em Base64.

### 1.1. Registo, Autenticação e Controlo Pub/Sub (Réplica ↔ `PubSubHub`)

| Fase / Direção | Formato da Mensagem | Descrição |
| --- | --- | --- |
| 1.º registo (Réplica → Hub) | `OLA;<id>;<chavePublicaB64>;<token>` | Pedido inicial de registo com chave pública Ed25519 (X.509 em Base64) e token de uso único gerado com `/replica-token`. |
| Ligações seguintes (Réplica → Hub) | `OLA;<id>` | Pedido de ligação de uma réplica já presente em `replicas.txt`. |
| Desafio (Hub → Réplica) | `DESAFIO;<nonceB64>` | Nonce aleatório de 32 bytes (`SecureRandom`) em Base64, único por ligação e descartado após uma tentativa. |
| Prova (Réplica → Hub) | `PROVA;<id>;<assinaturaB64>` | Assinatura Ed25519 sobre `"tpf-registo\|" + id + "\|" + nonceB64` (UTF-8). |
| Subscrição (Réplica → Hub) | `SUB;<topico>` | Subscrição de tópico após `PROVA` válida. A réplica `<id>` apenas pode subscrever `tpf-r-<id>` e `tpf-ctl`. |
| Publicação (Réplica → Hub) | `PUB;<topico>;<mensagem>` | Publicação num tópico. As réplicas apenas podem publicar no tópico `tpf-lider`. |

### 1.2. Tópicos e Mensagens de Aplicação (Líder ↔ Réplicas)

| Tópico | Produtor → Consumidor | Formato do Payload | Descrição |
| --- | --- | --- | --- |
| `tpf-r-<id>` | Líder → Réplica `<id>` | `STORE;<chunkId>;<hdrB64>;<binB64>` | Envia o cabeçalho `.hdr` e o criptograma `.bin` (ambos em Base64) para armazenamento na réplica `<id>`. |
| `tpf-ctl` | Líder → Todas as réplicas | _(Reservado para difusão nos sprints seguintes)_ | Canal de controlo em difusão subscrito por todas as réplicas autenticadas. |
| `tpf-lider` | Réplica → Líder (em processo) | `HB;<id>;<usados>;<quota>` | Heartbeat periódico (a cada `PERIODO_HB_MS = 2000 ms`) com bytes ocupados e quota total da réplica. |
| `tpf-lider` | Réplica → Líder (em processo) | `INVENTARIO;<id>;<chunkId1>,<chunkId2>,...` | Lista de chunks (`.bin`) que a réplica possui em `dados-<id>/`, enviada logo após cada autenticação. |
| `tpf-lider` | Réplica → Líder (em processo) | `ACK;<id>;<chunkId>;<sha256>` | Confirmação enviada **após** escrita atómica de `<chunkId>.bin` e `<chunkId>.hdr` em disco. |

---

## 2. Como Arrancar o Líder e Lançar N Réplicas

### 2.1. Arrancar o Líder (`tpf-lider`)

1. Configurar o token do bot Discord em `.env` (`BOT_TOKEN=...`), variável de ambiente `$env:BOT_TOKEN` ou `-Dtoken=...`.
2. Na pasta `Sprints/E2-3/tpf-lider`:
   ```powershell
   cd Sprints\E2-3\tpf-lider
   .\run.ps1
   ```

### 2.2. Gerar Tokens e Lançar N Réplicas (`tpf-replica`)

1. No Discord (com o papel `admin-arquivo`), executar `/replica-token` para cada nova réplica.
2. Em terminais separados na pasta `Sprints/E2-3/tpf-replica`:
   ```powershell
   cd Sprints\E2-3\tpf-replica
   .\run.ps1 r1 ws://localhost:8765 10485760 <TOKEN_1>
   .\run.ps1 r2 ws://localhost:8765 10485760 <TOKEN_2>
   .\run.ps1 r3 ws://localhost:8765 10485760 <TOKEN_3>
   ```
   Nos arranques seguintes (réplica já registada em `replicas.txt`), omitir o token:
   ```powershell
   .\run.ps1 r1 ws://localhost:8765 10485760
   ```

### 2.3. Executar a Experiência 5 (`Placement.choose`)

```powershell
cd Sprints\E2-3\tpf-lider
.\mvnw.cmd compile exec:java "-Dexec.mainClass=tpf.Placement"
```

---

## 3. Concorrência e Sincronização entre Threads

No processo do líder coexistem **quatro fontes de threads concorrentes**:
1. **Threads de eventos JDA (Discord)** (`/registar`, `/rajada`, `/estado`, `/replica-token`, `/replica-remover`, mensagens em `#arquivo`).
2. **Threads de callbacks do `WebSocketServer` (`PubSubHub`)** (`onOpen`, `onMessage`, `onClose`, `onError`).
3. **Thread do temporizador de selagem (`scheduler`)** (`SELAGEM_MS = 5000 ms`).
4. **Threads dos temporizadores de monitorização de heartbeats (`atualizarEstados`) e de `ACK_TIMEOUT_MS` (`aoExpirarRonda`)**.

- **`ReplicaRegistry`:** todos os métodos públicos são `synchronized` no monitor da instância. `reserveAndChoose` constrói o mapa de candidatas não-`MORTA`, executa `Placement.choose` e incrementa `reservados` numa única secção sincronizada atómica.
- **`Catalog`:** todos os métodos públicos são `synchronized` no monitor da instância e `gravarAtomico()` escreve num ficheiro `.tmp` antes de efetuar `Files.move(..., ATOMIC_MOVE)`.
- **`PubSubHub`:** usa `ConcurrentHashMap` para `subscricoes`, `tokens`, `sessoes` e `ligacoesPorReplica`, e sincroniza (`synchronized (this)`) o consumo do token e a escrita atómica de `replicas.txt` após `PROVA` válida.
- **`ProcessoReplicacao`:** cada chunk selado sincroniza as suas rondas, `pendentes`, `confirmadas` e `enviadosStore` em `synchronized (proc)`.

---

## 4. Respostas às Questões de Reflexão

1. **Porque é que o token é necessário, se a réplica já se autentica com Ed25519? O que acontece se um token for intercetado nos 10 minutos de validade?**
   O Ed25519 prova posse de uma chave privada, mas qualquer nó pode gerar um par de chaves Ed25519. No 1.º registo o líder ainda não conhece a chave pública da réplica; o token emitido pelo administrador com `/replica-token` autoriza a associação inicial (`id -> chavePublica`) em `replicas.txt`. Se o token for intercetado nos 10 minutos antes de ser usado, quem o intercetar pode consumi-lo uma única vez; quando a réplica legítima tentar registar-se, o token já terá sido consumido e o erro será imediatamente visível, podendo o administrador revogar a réplica intrusa com `/replica-remover`.

2. **Porque é que a réplica assina o `id` e um prefixo juntamente com o nonce, e não apenas o nonce?**
   O prefixo `"tpf-registo|"` assegura **separação de domínio** (impedindo a reutilização da assinatura noutros contextos/comandos do sistema) e o `id` assegura **vinculação de identidade** (garantindo que a assinatura do desafio pertence especificamente à réplica que declarou aquele `id` no `OLA`).

3. **Porque é que a escolha e a reserva têm de acontecer na mesma secção sincronizada? Dê um exemplo de execução que falharia sem isso.**
   Para evitar uma condição de corrida (*check-then-act*) sobre o espaço livre efetivo (`quota - usados - reservados`). Exemplo: a réplica `r1` tem `100 KB` livres (acima da margem) e dois chunks `C1` e `C2` de `68 KB` são selados em simultâneo em duas threads; se ambas lessem `livre = 100 KB` e escolhessem `r1` antes de qualquer uma somar `68 KB` a `reservados`, ambas enviariam `STORE` (`136 KB > 100 KB`) e o segundo falharia com `QUOTA`.

4. **Porque é que a durabilidade exige um mínimo absoluto (`W_MIN`) e também a maioria de R? O que muda com `R = 5`? Que risco se corre com W = 1, e que custo teria exigir R confirmações?**
   `W_MIN = 2` impede que para `R` pequeno (ex.: `R = 1` ou `R = 2`) um chunk seja considerado durável numa única réplica, enquanto `⌊R/2⌋+1` exige maioria quando `R` cresce. Com `R = 5`, o número de `ACK` necessários sobe de `2` para `max(2, ⌊5/2⌋+1) = 3`. Com `W = 1` corre-se o risco de perda total do chunk se a única réplica que confirmou falhar. Exigir `R` confirmações (`W = R`) degradaria a latência e a disponibilidade, pois qualquer réplica lenta ou em falha impediria o chunk de atingir `DURAVEL` até ao timeout e nova ronda.

5. **Num sistema com vários escritores, uma maioria serve para garantir consistência (quórum). Porque é que aqui não há esse problema? Pense em chunks imutáveis, identificados pelo hash, e num único líder.**
   Quóruns de leitura/escrita resolvem conflitos entre escritas concorrentes sobre dados mutáveis. Aqui existe **um único líder** que atribui LSNs e sela chunks, e os chunks são **imutáveis** e **endereçados pelo seu hash SHA-256** (`chunkId`). Como o conteúdo de um `chunkId` nunca muda nem existem versões concorrentes, a maioria serve apenas para garantir durabilidade e tolerância a falhas de armazenamento.

6. **Qual é o efeito de α na distribuição? Com α = 0, o espaço livre ainda influencia a escolha de alguma forma?**
   O parâmetro $\alpha$ controla o peso $\text{livre}^\alpha$ no rendezvous hashing: $\alpha = 1$ produz probabilidade proporcional ao espaço livre; $\alpha > 1$ concentra ainda mais escolhas nas réplicas com mais espaço livre; $\alpha = 0$ torna $\text{livre}^0 = 1$, distribuindo uniformemente entre as réplicas elegíveis. Mesmo com $\alpha = 0$, o espaço livre continua a influenciar a escolha através da condição de admissão `livre >= tamanho + MARGEM_BYTES`, que exclui réplicas sem espaço suficiente.

7. **Porque é que a réplica só pode enviar `ACK` depois de gravar os ficheiros com `ATOMIC_MOVE`?**
   Porque o `ACK` garante ao líder que a cópia está persistida e íntegra em disco. Enviar `ACK` antes de concluir a escrita e o `ATOMIC_MOVE` permitiria que uma falha a meio da escrita deixasse dados corrompidos ou ausentes depois de o líder já ter registado a cópia em `catalogo.txt` e declarado o chunk `DURAVEL`.

8. **Porque é que o líder usa o id autenticado da ligação, e não o `<id>` escrito no `ACK`?**
   Para impedir falsificação de identidade (*spoofing*): uma réplica maliciosa poderia enviar múltiplos `ACK` com `<id>` de outras réplicas através da sua própria ligação WebSocket para fazer um chunk parecer replicado em `R` nós distintos quando apenas existe numa réplica.
