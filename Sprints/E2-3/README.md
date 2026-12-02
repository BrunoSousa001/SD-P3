# TPF · Sprint E2-03 — Replicação Pub/Sub WebSocket, Autenticação Ed25519 e Colocação Ponderada

Este diretório contém a implementação do **Sprint E2-03** dividida em dois projetos Maven:
- `tpf-lider` — Líder (`LeaderBot`), Hub Pub/Sub WebSocket (`PubSubHub`), Registo e Monitorização de Réplicas (`ReplicaRegistry`, `HeartbeatMonitor`), Colocação por Rendezvous Hashing Ponderado (`Placement`) e Catálogo Atómico (`Catalog`, `EntradaCatalogo`).
- `tpf-replica` — Serviço de Réplica Voluntária (`ReplicaService`), que gere o par de chaves Ed25519 em `dados-<id>/`, autentica-se por desafio-resposta, envia heartbeats e inventário, armazena chunks cifrados (`<chunkId>.bin` e `<chunkId>.hdr`) e confirma com `ACK` após escrita atómica.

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

### 1.3. Formato dos Ficheiros Persistentes no Líder

- **`replicas.txt`** (reescrito com ficheiro temporário + `ATOMIC_MOVE` após cada `PROVA` de 1.º registo ou `/replica-remover`):
  ```text
  <id>;<chavePublicaB64>
  ```
- **`catalogo.txt`** (reescrito com ficheiro temporário + `ATOMIC_MOVE` a cada alteração):
  ```text
  <chunkId>;<lsnDe>;<lsnAte>;<tamanho>;<replica1>,<replica2>,...;<SELADO|DURAVEL>
  ```

---

## 2. Como Arrancar o Líder e Lançar N Réplicas

### 2.1. Arrancar o Líder (`tpf-lider`)

1. Configurar o token do bot Discord em `.env` (`BOT_TOKEN=...`), variável de ambiente `$env:BOT_TOKEN` ou `-Dtoken=...`.
2. Na pasta `Sprints/E2-3/tpf-lider`:
   ```powershell
   cd Sprints\E2-3\tpf-lider
   .\run.ps1
   ```
   O líder inicia o bot Discord e o `PubSubHub` WebSocket no porto `8765` (configurável com `-Dtpf.porto=8765`).

### 2.2. Gerar Tokens e Lançar N Réplicas (`tpf-replica`)

1. No Discord (com uma conta que possua o papel `admin-arquivo`), executar `/replica-token` uma vez por cada nova réplica a registar. A resposta é **efémera** (visível apenas para o administrador).
2. Abrir um terminal para cada réplica na pasta `Sprints/E2-3/tpf-replica` e executar:
   ```powershell
   cd Sprints\E2-3\tpf-replica

   # 1.º registo de 3 réplicas (com token de uso único):
   .\run.ps1 r1 ws://localhost:8765 10485760 <TOKEN_1>
   .\run.ps1 r2 ws://localhost:8765 10485760 <TOKEN_2>
   .\run.ps1 r3 ws://localhost:8765 10485760 <TOKEN_3>
   ```
   Ou diretamente com o wrapper Maven:
   ```powershell
   .\mvnw.cmd compile exec:java "-Dexec.args=r1 ws://localhost:8765 10485760 <TOKEN_1>"
   ```
3. **Arranques seguintes (réplica já registada em `replicas.txt`):** não é necessário passar token; a réplica reutiliza o par de chaves guardado em `dados-<id>/`:
   ```powershell
   .\run.ps1 r1 ws://localhost:8765 10485760
   ```
4. **Executar a Experiência 5 (distribuição de `Placement.choose` para 10 000 chunks com $\alpha \in \{1, 0, 2\}$):**
   ```powershell
   cd Sprints\E2-3\tpf-lider
   .\mvnw.cmd compile exec:java "-Dexec.mainClass=tpf.Placement"
   ```
5. **Simulação de falhas (Experiências 8 e 9):**
   - Experiência 8 (responder com hash errado no `ACK`): adicionar `-Dtpf.falhaHash=true` ao comando da réplica.
   - Experiência 9 (responder com `id` de outra réplica no `ACK`): adicionar `-Dtpf.falhaId=r1` ao comando da réplica.

---

## 3. Concorrência e Sincronização entre Threads

No processo do líder coexistem **quatro fontes de threads concorrentes**:
1. **Threads de eventos JDA (Discord):** executam `onSlashCommandInteraction` (`/registar`, `/rajada`, `/estado`, `/replica-token`, `/replica-remover`) e `onMessageReceived` (mensagens no canal `#arquivo`).
2. **Threads de callbacks do `WebSocketServer` (`PubSubHub`):** executam `onOpen`, `onMessage`, `onClose` e `onError` para cada ligação de réplica, processando `OLA`, `PROVA`, `SUB` e entregando `PUB;tpf-lider;...` (`HB`, `INVENTARIO`, `ACK`) em processo ao `LeaderBot`.
3. **Thread do temporizador de selagem (`scheduler`):** dispara ao fim de `SELAGEM_MS` (5 s) após o primeiro registo de um chunk aberto para executar `selarEGravarChunk()`.
4. **Threads dos temporizadores de monitorização de heartbeats e de `ACK_TIMEOUT_MS` (`scheduler`):** executam periodicamente `replicaRegistry.atualizarEstados(agora)` (a cada 500 ms) e a verificação de fim de ronda `aoExpirarRonda(proc, ronda)` ao fim de `ACK_TIMEOUT_MS` (4000 ms).

### Estruturas Partilhadas e Mecanismos de Sincronização

| Estrutura / Classe | Threads que Acedem | Como Está Sincronizada |
| --- | --- | --- |
| **`LeaderBot` (`ultimoLsn`, `chunkAberto`, `registos.log`)** | Threads JDA, thread da `/rajada` e temporizador de selagem (`SELAGEM_MS`) | Métodos `registar`, `selarEGravarChunk` e `forcarSelagem` são `synchronized` na instância de `LeaderBot`, serializando a atribuição de LSN, o `fsync` em `registos.log` e a rotação/selagem do chunk aberto. |
| **`ReplicaRegistry` (`monitores`, `inventarios`, `removidas`)** | Callbacks WebSocket (`HB`, `INVENTARIO`, `ACK`), temporizador de `atualizarEstados`, selagem/rondas (`reserveAndChoose`, `libertar`) e JDA (`/estado`, `/replica-remover`) | Todos os métodos públicos (`onHeartbeat`, `onInventario`, `atualizarEstados`, `reserveAndChoose`, `confirmarReserva`, `libertar`, `remover`, `listarMonitores`) são `synchronized` no monitor do `ReplicaRegistry`. Em particular, `reserveAndChoose` filtra réplicas não-`MORTA`, invoca `Placement.choose` e incrementa `reservados` **dentro da mesma secção crítica atómica**. |
| **`Catalog` (`entradas`, `catalogo.txt`)** | Selagem (`adicionar`), callbacks WebSocket (`confirmar` ao receber `ACK`) e JDA (`/estado`) | Todos os métodos (`carregar`, `adicionar`, `confirmar`, `copias`, `listar`, `contarChunksReplica`, `gravarAtomico`) são `synchronized` no monitor de `Catalog`. A persistência em `catalogo.txt` usa escrita para `catalogo.txt.tmp` seguida de `Files.move(..., ATOMIC_MOVE)`. |
| **`PubSubHub` (`subscricoes`, `tokens`, `sessoes`, `replicasRegistadas`, `replicas.txt`)** | Threads do `WebSocketServer`, threads de envio de `STORE` (`publish`) e JDA (`/replica-token`, `/replica-remover`) | `subscricoes`, `tokens`, `sessoes` e `ligacoesPorReplica` usam `ConcurrentHashMap` / `ConcurrentHashMap.newKeySet()`. A verificação e consumo do token, atualização de `replicasRegistadas` e escrita atómica de `replicas.txt` (`ATOMIC_MOVE`) ocorrem em blocos `synchronized (this)` no `PubSubHub`. |
| **`ProcessoReplicacao` (`tentadas`, `pendentes`, `confirmadas`, `enviadosStore`)** | Selagem (1.ª ronda), callbacks WebSocket (`tratarAck`) e temporizador `ACK_TIMEOUT_MS` (`aoExpirarRonda`) | O mapa `replicacoes` é um `ConcurrentHashMap<String, ProcessoReplicacao>` e todas as transições sobre um chunk (`executarRondaReplicacao`, `tratarAck`, `aoExpirarRonda`) sincronizam em `synchronized (proc)`. |

---

## 4. Respostas às Questões de Reflexão

### 1. Porque é que o token é necessário, se a réplica já se autentica com Ed25519? O que acontece se um token for intercetado nos 10 minutos de validade?
O par de chaves Ed25519 garante **autenticidade e posse de uma chave privada**, mas por si só não garante **autorização** (qualquer atacante pode gerar um par de chaves Ed25519 válido). Como no 1.º registo o líder ainda não conhece a chave pública da nova réplica (modelo *Trust On First Use* autorizado), o token de uso único gerado por `/replica-token` funciona como credencial de autorização emitida pelo administrador para vincular (`bind`) o identificador `<id>` àquela chave pública em `replicas.txt`.
Se um token for intercetado durante os 10 minutos de validade antes de a réplica legítima o usar, o atacante poderá registar a sua própria chave pública com esse token; contudo, como o token é **de uso único**, quando a réplica legítima tentar usar o mesmo token será recusada (ou vice-versa), tornando a intrusão imediatamente detetável pelo administrador (que pode revogar a réplica com `/replica-remover <id>`).

### 2. Porque é que a réplica assina o `id` e um prefixo juntamente com o nonce, e não apenas o nonce?
Assinar `"tpf-registo|" + id + "|" + nonceB64` garante duas propriedades criptográficas essenciais:
1. **Separação de domínio (*domain separation*) pelo prefixo `"tpf-registo|"`:** impede que uma assinatura gerada neste protocolo possa ser reutilizada num contexto ou comando diferente (por exemplo, nos desafios de posse de sprints futuros) caso a mesma chave Ed25519 seja usada noutros subprotocolos.
2. **Vinculação de identidade (*identity binding*) pelo `id`:** vincula criptograficamente a assinatura ao identificador `<id>` declarado no `OLA`. Evita ataques de *unknown key-share* ou de confusão de identidade onde uma assinatura sobre um nonce isolado pudesse ser reencaminhada sob outro `id`.

### 3. Porque é que a escolha e a reserva têm de acontecer na mesma secção sincronizada? Dê um exemplo de execução que falharia sem isso.
Se o cálculo do espaço livre / escolha (`Placement.choose`) e a atualização de `reservados` não fossem executados atomicamente na mesma secção sincronizada, ocorreria uma condição de corrida (*race condition* do tipo *check-then-act*) sempre que dois chunks fossem selados em simultâneo.
**Exemplo de falha:** Suponha-se que a réplica `r1` tem `100 KB` livres (após descontar `MARGEM_BYTES`) e que dois chunks `C1` e `C2`, ambos de `68 KB`, são selados ao mesmo tempo na Thread A (temporizador de selagem) e na Thread B (`/rajada`):
1. A Thread A lê `livre(r1) = 100 KB >= 68 KB` e escolhe `r1` para `C1`, antes de somar `68 KB` a `reservados`.
2. A Thread B lê `livre(r1) = 100 KB >= 68 KB` (porque a reserva de `C1` ainda não foi registada) e também escolhe `r1` para `C2`.
3. Ambas enviam `STORE` para `r1` (`68 KB + 68 KB = 136 KB > 100 KB`), fazendo com que o segundo `STORE` exceda a quota da réplica e seja recusado com `QUOTA`.

### 4. Porque é que a durabilidade exige um mínimo absoluto (`W_MIN`) e também a maioria de R? O que muda com `R = 5`? Que risco se corre com W = 1, e que custo teria exigir R confirmações?
- **Porquê `W_MIN = 2` e maioria de `R` (`⌊R/2⌋+1`):** A maioria relativa (`⌊R/2⌋+1`) acompanha o crescimento do fator de replicação `R`, mas se `R` fosse configurado para `1` ou `2`, a fórmula `⌊R/2⌋+1` permitiria `W = 1` (para `R = 1`). O mínimo absoluto `W_MIN = 2` garante que nenhum chunk é considerado `DURAVEL` sem estar gravado em **pelo menos duas réplicas independentes**.
- **O que muda com `R = 5`:** Com `R = 3`, `max(2, ⌊3/2⌋+1) = max(2, 2) = 2` confirmações. Com `R = 5`, a maioria passa a `⌊5/2⌋+1 = 3`, logo `max(2, 3) = 3` confirmações necessárias para `DURAVEL` (tolerando a perda simultânea de 2 réplicas).
- **Risco de `W = 1`:** Com `W = 1`, o chunk seria dado como durável mal uma única réplica confirmasse; se essa única réplica falhasse antes de as restantes receberem o chunk, os dados perder-se-iam irremediavelmente (*single point of failure*).
- **Custo de exigir `R` confirmações (`W = R`):** Reduz a disponibilidade e aumenta a latência de cauda — basta uma das `R` réplicas escolhidas estar lenta ou falhar para bloquear a transição a `DURAVEL` até expirar `ACK_TIMEOUT_MS` e concluir uma nova ronda.

### 5. Num sistema com vários escritores, uma maioria serve para garantir consistência (quórum). Porque é que aqui não há esse problema? Pense em chunks imutáveis, identificados pelo hash, e num único líder.
Em sistemas com múltiplos escritores e dados mutáveis, quóruns de escrita e leitura ($W + R_{leitura} > R$) servem para garantir interseção entre conjuntos de réplicas e distinguir a versão mais recente de versões obsoletas (evitando conflitos *write-write* e leituras *stale*).
Aqui esse problema de consistência **não existe** por três razões:
1. **Imutabilidade:** um chunk selado nunca é modificado (*append-only* / *write-once*).
2. **Endereçamento pelo conteúdo (*Content-Addressed Storage*):** o `chunkId` é o `SHA-256` do próprio criptograma `.bin`. É impossível existirem duas versões diferentes com o mesmo `chunkId`.
3. **Líder único:** existe apenas um escritor (`LeaderBot`) que atribui LSNs sequenciais e sela chunks. Por isso, a maioria de `ACK`s serve aqui exclusivamente como **critério de durabilidade e tolerância a falhas**, e não para desambiguar versões concorrentes.

### 6. Qual é o efeito de α na distribuição? Com α = 0, o espaço livre ainda influencia a escolha de alguma forma?
Na fórmula de pontuação $S_i = \frac{\text{livre}_i^\alpha}{-\ln(u_i)}$, a probabilidade teórica de a réplica $i$ obter a maior pontuação entre os candidatos elegíveis é proporcional a $\text{livre}_i^\alpha$, isto é, $P(i) = \frac{\text{livre}_i^\alpha}{\sum_j \text{livre}_j^\alpha}$:
- **$\alpha = 1$:** a probabilidade de escolha é diretamente proporcional ao espaço livre de cada réplica (ex.: para 8, 2, 4 e 6 MB obtém-se ~40 %, ~10 %, ~20 % e ~30 %).
- **$\alpha > 1$ (ex.: $\alpha = 2$):** amplifica a preferência pelas réplicas com mais espaço livre (com $\alpha = 2$, a réplica de 8 MB recebe $\frac{64}{64+4+16+36} \approx 53{,}3\%$).
- **$\alpha = 0$:** temos $\text{livre}_i^0 = 1$, pelo que todas as réplicas elegíveis têm o mesmo peso (distribuição uniforme de ~25 % para cada uma das 4 réplicas). **Contudo, o espaço livre continua a influenciar a elegibilidade**, porque o filtro de admissão exige `livre >= tamanho + MARGEM_BYTES`: uma réplica cujo espaço livre desça abaixo de `tamanho + MARGEM_BYTES` é excluída dos candidatos mesmo com $\alpha = 0$.

### 7. Porque é que a réplica só pode enviar `ACK` depois de gravar os ficheiros com `ATOMIC_MOVE`?
O `ACK` é o compromisso de durabilidade da réplica perante o líder. Se a réplica enviasse o `ACK` antes de os ficheiros `<chunkId>.bin` e `<chunkId>.hdr` estarem completamente escritos e movidos atomicamente (`ATOMIC_MOVE`) para o seu caminho definitivo:
1. Um *crash* da réplica (ou falha de energia) a meio da escrita deixaria um ficheiro truncado, corrompido ou inexistente em disco, embora o líder já tivesse contabilizado essa réplica como cópia confirmada em `catalogo.txt` e potencialmente marcado o chunk como `DURAVEL`.
2. A escrita prévia num ficheiro `.tmp` seguida de `ATOMIC_MOVE` garante que nunca fica visível em `dados-<id>/` um ficheiro `.bin` ou `.hdr` parcialmente escrito (por exemplo, durante a listagem do `INVENTARIO`).

### 8. Porque é que o líder usa o id autenticado da ligação, e não o `<id>` escrito no `ACK`?
Porque o campo `<id>` escrito no texto do payload `ACK;<id>;<chunkId>;<sha256>` é controlado pelo cliente e pode ser falsificado por uma réplica comprometida ou maliciosa (*spoofing*). Se o líder confiasse apenas no `<id>` textual da mensagem, uma única réplica maliciosa (ex.: `r3`) a quem tivesse sido enviado `STORE` (ou que adivinhasse o `chunkId`) poderia enviar três mensagens `ACK;r1;...`, `ACK;r2;...` e `ACK;r3;...` pela sua própria ligação WebSocket, enganando o líder para acreditar que três réplicas distintas guardaram o chunk (` ataque Sybil / spoofing de confirmação`). Ao vincular cada `WebSocket` ao `replicaId` autenticado por desafio-resposta Ed25519 no `PubSubHub` e exigir `idMensagem.equals(idAutenticado)` **e** que `idAutenticado` tenha recebido `STORE`, uma réplica nunca pode confirmar em nome de outra.
